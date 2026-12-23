package detector_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

func reasonBody(reason string) any {
	return map[string]any{"error": map[string]any{"errors": []any{map[string]any{"reason": reason}}}}
}

func TestRateLimitsAnd5xxAreRetriedWithinOneCall(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		e.gmail.FailNext(1, 403, reasonBody("userRateLimitExceeded"))
		e.gmail.FailNext(1, 503, nil)
		if _, err := e.gmail.Client().Profile(e.ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOther403sAreFinal(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		e.gmail.FailNext(1, 403, reasonBody("insufficientPermissions"))
		_, err := e.gmail.Client().Profile(e.ctx)
		var he *gmail.HTTPError
		if !errors.As(err, &he) || he.Status != 403 || he.Reason != "insufficientPermissions" {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestWorkerBacksOffAndRecovers(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		// Each tick makes 4 attempts (3 retries); fail two whole ticks.
		e.gmail.FailNext(8, 500, nil)
		w := e.worker(time.Hour)
		eventually(t, "baseline after failures", e.hasCursor)

		id := e.gmail.Add("thread-a", []string{label}, time.Time{})
		if out, err := w.TickNow(e.ctx); err != nil || out != events(1) {
			t.Fatalf("tick = %+v, %v", out, err)
		}
		if got := e.messageIDs(); !slices.Equal(got, []string{id}) {
			t.Fatalf("reported %v", got)
		}
	})
}

func TestPanicInTickBacksOffInsteadOfKillingTheWorker(t *testing.T) {
	calls := 0
	tick := func(context.Context, subscription.Subscription) (detector.Outcome, error) {
		calls++
		if calls < 3 {
			panic("boom")
		}
		return detector.Outcome{}, nil
	}
	w := watch.StartWorker(subscription.Subscription{Identity: "personal", Slug: "x"}, tick, time.Hour, watch.Backoff{Base: time.Millisecond, Max: 5 * time.Millisecond}, quiet)
	defer w.Stop()
	eventually(t, "recovery", func() bool {
		_, err := w.TickNow(t.Context())
		return err == nil
	})
}

func TestBackoffGrowsToTheCap(t *testing.T) {
	b := watch.Backoff{Base: 100 * time.Millisecond, Max: time.Second}
	for i, base := range []time.Duration{100, 200, 400, 800, 1000, 1000, 1000} {
		base *= time.Millisecond
		if d := b.Delay(i + 1); d < base || d > base+base/5 {
			t.Fatalf("Delay(%d) = %v, want about %v", i+1, d, base)
		}
	}
	if d := b.Delay(1000); d > time.Second+time.Second/5 {
		t.Fatalf("Delay(1000) = %v", d)
	}
	b = watch.Backoff{Base: time.Minute, Max: 5 * time.Minute}
	for n := 1; n < 100; n++ { // a large base must not overflow
		if d := b.Delay(n); d < b.Base || d > b.Max+b.Max/5 {
			t.Fatalf("Base %v: Delay(%d) = %v", b.Base, n, d)
		}
	}
}
