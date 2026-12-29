// Package watch runs one supervised goroutine per subscription and reconciles them
// with the subscription source.
package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/subscription"
)

type TickFunc func(context.Context, subscription.Subscription) (detector.Outcome, error)

type Backoff struct {
	Base, Max time.Duration
}

// Delay grows exponentially with the failure count, up to Max, plus up to 20% jitter.
func (b Backoff) Delay(failures int) time.Duration {
	d := b.Max
	if n := failures - 1; b.Base <= b.Max>>n {
		d = b.Base << n
	}
	return d + time.Duration(rand.Int64N(int64(d)/5+1))
}

var errStopped = errors.New("watch: worker stopped")

type result struct {
	out detector.Outcome
	err error
}

type tickReq struct {
	trigger detector.Trigger
	reply   chan result
}

// Worker ticks every Poll as the periodic catch-up, ticks at once on a hint, and backs
// off after a failed tick. A panic in a tick counts as a failed tick.
type Worker struct {
	sub     subscription.Subscription
	tick    TickFunc
	poll    time.Duration
	backoff Backoff
	log     *slog.Logger

	hints  chan struct{}
	now    chan tickReq
	cancel context.CancelFunc
	done   chan struct{}
	// failure is why the last tick failed, or nil.
	failure atomic.Pointer[error]
}

// StartWorker starts the worker's goroutine; Stop ends it.
func StartWorker(sub subscription.Subscription, tick TickFunc, poll time.Duration, backoff Backoff, log *slog.Logger) *Worker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &Worker{
		sub: sub, tick: tick, poll: poll, backoff: backoff, log: log.With("subscription", sub.Key()),
		hints: make(chan struct{}, 1), now: make(chan tickReq), cancel: cancel, done: make(chan struct{}),
	}
	go w.supervise(ctx)
	return w
}

// Hint asks for a tick now, as a push notification would. Hints coalesce.
func (w *Worker) Hint() {
	select {
	case w.hints <- struct{}{}:
	default:
	}
}

// TickNow runs one tick and returns its result (for tests and tooling).
func (w *Worker) TickNow(ctx context.Context) (detector.Outcome, error) {
	reply := make(chan result, 1)
	req := tickReq{trigger: detector.TriggerFromContext(ctx), reply: reply}
	select {
	case w.now <- req:
	case <-ctx.Done():
		return detector.Outcome{}, ctx.Err()
	case <-w.done:
		return detector.Outcome{}, errStopped
	}
	r := <-reply
	return r.out, r.err
}

// Failure returns why the last tick failed, or nil.
func (w *Worker) Failure() error {
	if err := w.failure.Load(); err != nil {
		return *err
	}
	return nil
}

func (w *Worker) Stop() {
	w.cancel()
	<-w.done
}

// supervise restarts the loop if it ever dies outside a tick.
func (w *Worker) supervise(ctx context.Context) {
	defer close(w.done)
	for ctx.Err() == nil {
		func() {
			defer func() {
				if p := recover(); p != nil {
					w.log.Error("worker crashed; restarting", "panic", p, "stack", string(debug.Stack()))
				}
			}()
			w.loop(ctx)
		}()
		select {
		case <-ctx.Done():
		case <-time.After(w.backoff.Base):
		}
	}
}

func (w *Worker) loop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	failures := 0
	hinted := false // a hint started one of the failed ticks, so the retries count as hinted
	for {
		var reply chan result
		trigger := detector.TriggerPoll
		// Hints do not bypass failure backoff; one pending hint stays buffered until the timer fires.
		var hints <-chan struct{}
		if failures == 0 {
			hints = w.hints
		}
		select {
		case <-ctx.Done():
			return
		case <-hints:
			trigger = detector.TriggerHint
		default:
			select {
			case <-ctx.Done():
				return
			case <-hints:
				trigger = detector.TriggerHint
			case <-timer.C:
				if hinted {
					trigger = detector.TriggerHint
				}
				if failures > 0 {
					select {
					case <-w.hints:
						trigger = detector.TriggerHint
					default:
					}
				}
			case req := <-w.now:
				reply = req.reply
				trigger = req.trigger
			}
		}
		r := w.run(detector.WithTrigger(ctx, trigger))
		if r.err == nil {
			w.failure.Store(nil)
		} else if ctx.Err() == nil {
			w.failure.Store(&r.err)
		}
		if reply != nil {
			reply <- r
		}
		next := w.poll
		if r.err != nil && ctx.Err() == nil {
			failures++
			hinted = hinted || trigger == detector.TriggerHint
			next = w.backoff.Delay(failures)
			w.log.Warn("tick failed", "failures", failures, "retry_in", next, "error", r.err)
		} else {
			failures, hinted = 0, false
		}
		timer.Reset(next)
	}
}

func (w *Worker) run(ctx context.Context) (r result) {
	defer func() {
		if p := recover(); p != nil {
			r = result{err: fmt.Errorf("panic: %v", p)}
		}
	}()
	out, err := w.tick(ctx, w.sub)
	return result{out, err}
}
