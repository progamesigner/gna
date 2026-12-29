package watch_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

func TestWorkerGatesHintsDuringFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		type attempt struct {
			at      time.Time
			doneAt  time.Time
			trigger detector.Trigger
		}
		var attempts []attempt
		var w *watch.Worker
		wReady := make(chan struct{})

		tick := func(ctx context.Context, _ subscription.Subscription) (detector.Outcome, error) {
			<-wReady
			start := time.Now()
			mu.Lock()
			n := len(attempts) + 1
			mu.Unlock()

			// Simulate a 100ms tick that fails twice while push hints arrive during each failure.
			if n <= 2 {
				time.Sleep(100 * time.Millisecond)
				w.Hint()
				done := time.Now()
				mu.Lock()
				attempts = append(attempts, attempt{at: start, doneAt: done, trigger: detector.TriggerFromContext(ctx)})
				mu.Unlock()
				return detector.Outcome{}, errors.New("gmail 503")
			}
			done := time.Now()
			mu.Lock()
			attempts = append(attempts, attempt{at: start, doneAt: done, trigger: detector.TriggerFromContext(ctx)})
			mu.Unlock()
			return detector.Outcome{}, nil
		}

		sub := subscription.Subscription{Identity: "personal", Slug: "billing"}
		w = watch.StartWorker(sub, tick, 5*time.Minute, watch.Backoff{Base: time.Second, Max: 5 * time.Minute}, quiet)
		defer w.Stop()
		close(wReady)

		// Let the first (100ms, failing) tick finish.
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got := slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 1 {
			t.Fatalf("after first failure: attempts = %d, want 1", len(got))
		}
		if w.Failure() == nil {
			t.Fatal("expected recorded failure after failed tick")
		}

		// Queue another hint while in backoff; it must not bypass the 1s initial backoff.
		w.Hint()
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 1 {
			t.Fatalf("before first backoff deadline: attempts = %d, want 1", len(got))
		}

		// Advance past 1s + 20% jitter plus the 100ms second tick; the retained hint runs attempt 2.
		time.Sleep(305 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 2 {
			t.Fatalf("after first backoff deadline: attempts = %d, want 2", len(got))
		}
		if wait := got[1].at.Sub(got[0].doneAt); wait < time.Second || wait > 1200*time.Millisecond {
			t.Fatalf("first backoff wait = %v, want [1s, 1.2s]", wait)
		}
		if got[1].trigger != detector.TriggerHint {
			t.Fatalf("attempt 2 trigger = %q, want %q", got[1].trigger, detector.TriggerHint)
		}

		// Second failure backs off for 2s..2.4s even with a hint; subtract time since doneAt.
		w.Hint()
		remainingBeforeMin := 2*time.Second - time.Since(got[1].doneAt) - time.Millisecond
		if remainingBeforeMin > 0 {
			time.Sleep(remainingBeforeMin)
			synctest.Wait()
		}
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 2 {
			t.Fatalf("before second backoff deadline: attempts = %d, want 2", len(got))
		}

		remainingPastMax := 2405*time.Millisecond - time.Since(got[1].doneAt)
		if remainingPastMax > 0 {
			time.Sleep(remainingPastMax)
			synctest.Wait()
		}
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 3 {
			t.Fatalf("after second backoff deadline: attempts = %d, want 3", len(got))
		}
		if wait := got[2].at.Sub(got[1].doneAt); wait < 2*time.Second || wait > 2400*time.Millisecond {
			t.Fatalf("second backoff wait = %v, want [2s, 2.4s]", wait)
		}
		if got[2].trigger != detector.TriggerHint {
			t.Fatalf("attempt 3 trigger = %q, want %q", got[2].trigger, detector.TriggerHint)
		}
		if w.Failure() != nil {
			t.Fatalf("expected failure cleared after recovery, got %v", w.Failure())
		}

		// No redundant duplicate tick runs immediately after the recovered tick.
		time.Sleep(10 * time.Second)
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 3 {
			t.Fatalf("unexpected extra tick after recovery: attempts = %d, want 3", len(got))
		}

		// Once healthy, a new hint wakes the worker immediately without waiting for Poll.
		beforeHint := time.Now()
		w.Hint()
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(attempts)
		mu.Unlock()
		if len(got) != 4 {
			t.Fatalf("after healthy hint: attempts = %d, want 4", len(got))
		}
		if got[3].trigger != detector.TriggerHint {
			t.Fatalf("attempt 4 trigger = %q, want %q", got[3].trigger, detector.TriggerHint)
		}
		if delay := got[3].at.Sub(beforeHint); delay != 0 {
			t.Fatalf("healthy hint delay = %v, want 0", delay)
		}
	})
}

func TestWorkerBackoffRetryWithoutHintUsesPollTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var triggers []detector.Trigger

		tick := func(ctx context.Context, _ subscription.Subscription) (detector.Outcome, error) {
			mu.Lock()
			triggers = append(triggers, detector.TriggerFromContext(ctx))
			n := len(triggers)
			mu.Unlock()
			if n == 1 {
				return detector.Outcome{}, errors.New("transient error")
			}
			return detector.Outcome{}, nil
		}

		sub := subscription.Subscription{Identity: "personal", Slug: "billing"}
		w := watch.StartWorker(sub, tick, 5*time.Minute, watch.Backoff{Base: time.Second, Max: 5 * time.Minute}, quiet)
		defer w.Stop()

		synctest.Wait()
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got := slices.Clone(triggers)
		mu.Unlock()
		if len(got) != 1 {
			t.Fatalf("before backoff deadline: triggers = %v, want 1 attempt", got)
		}

		time.Sleep(205 * time.Millisecond)
		synctest.Wait()
		mu.Lock()
		got = slices.Clone(triggers)
		mu.Unlock()
		if !slices.Equal(got, []detector.Trigger{detector.TriggerPoll, detector.TriggerPoll}) {
			t.Fatalf("triggers = %v, want [poll poll]", got)
		}
	})
}

func TestWorkerRetainsHintArrivingDuringSuccessfulBackoffRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var triggers []detector.Trigger
		inRetry := make(chan struct{})
		releaseRetry := make(chan struct{})

		tick := func(ctx context.Context, _ subscription.Subscription) (detector.Outcome, error) {
			mu.Lock()
			triggers = append(triggers, detector.TriggerFromContext(ctx))
			n := len(triggers)
			mu.Unlock()
			switch n {
			case 1:
				return detector.Outcome{}, errors.New("transient error")
			case 2:
				close(inRetry)
				<-releaseRetry
			}
			return detector.Outcome{}, nil
		}

		sub := subscription.Subscription{Identity: "personal", Slug: "billing"}
		w := watch.StartWorker(sub, tick, 5*time.Minute, watch.Backoff{Base: time.Second, Max: 5 * time.Minute}, quiet)
		defer w.Stop()

		synctest.Wait()
		time.Sleep(1205 * time.Millisecond)
		<-inRetry

		// A hint arriving during the retry must still trigger a follow-up tick once it succeeds.
		w.Hint()
		close(releaseRetry)
		synctest.Wait()

		mu.Lock()
		got := slices.Clone(triggers)
		mu.Unlock()
		if !slices.Equal(got, []detector.Trigger{detector.TriggerPoll, detector.TriggerPoll, detector.TriggerHint}) {
			t.Fatalf("triggers = %v, want [poll poll hint]", got)
		}
	})
}

// Gmail was read because of a hint, so mail found by the retries is not a fallback catch-up.
func TestWorkerRetryOfAFailedHintKeepsTheHintTrigger(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var triggers []detector.Trigger
		tick := func(ctx context.Context, _ subscription.Subscription) (detector.Outcome, error) {
			mu.Lock()
			defer mu.Unlock()
			triggers = append(triggers, detector.TriggerFromContext(ctx))
			if n := len(triggers); n == 2 || n == 3 {
				return detector.Outcome{}, errors.New("gmail 503")
			}
			return detector.Outcome{}, nil
		}

		sub := subscription.Subscription{Identity: "personal", Slug: "billing"}
		w := watch.StartWorker(sub, tick, 5*time.Minute, watch.Backoff{Base: time.Second, Max: 5 * time.Minute}, quiet)
		defer w.Stop()
		synctest.Wait()
		w.Hint()
		// The two retries, then the next periodic poll.
		time.Sleep(10 * time.Minute)
		synctest.Wait()

		mu.Lock()
		defer mu.Unlock()
		want := []detector.Trigger{detector.TriggerPoll, detector.TriggerHint, detector.TriggerHint,
			detector.TriggerHint, detector.TriggerPoll}
		if len(triggers) < len(want) || !slices.Equal(triggers[:len(want)], want) {
			t.Fatalf("triggers = %v, want %v", triggers, want)
		}
	})
}
