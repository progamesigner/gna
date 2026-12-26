package detector_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/fakepubsub"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

func TestPushHintVersusFallbackCatchupCount(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		e.d.PushActive = func(context.Context, subscription.Subscription) (bool, error) { return true, nil }

		ps := fakepubsub.New(t)
		ps.PollWait = 10 * time.Millisecond
		e.gmail.OnChange(ps.PublishGmail)

		// Register Gmail watch so fakegmail emits Pub/Sub messages on matching label changes.
		if _, err := e.gmail.Client().Watch(e.ctx, "projects/p/topics/gmail", []string{label}); err != nil {
			t.Fatal(err)
		}

		m := &watch.Manager{
			FilterKeys: map[string]string{"gmail": "label"},
			Store:      e.db,
			Tick:       e.d.Tick,
			Poll:       time.Hour,
			Backoff:    watch.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
			Log:        quiet,
		}
		t.Cleanup(m.StopAll)
		m.Reload(e.ctx)
		eventually(t, "baseline", e.hasCursor)

		runner := &pubsub.Runner{
			NewClient:    func(context.Context, pubsub.Config) (*pubsub.Client, error) { return ps.Client(), nil },
			OnHint:       func(email string) int { return m.HintAccount("gmail", email) },
			Backoff:      func(int) time.Duration { return 5 * time.Millisecond },
			MinEmptyWait: 5 * time.Millisecond,
			Log:          quiet,
		}
		t.Cleanup(runner.Stop)
		psCfg := pubsub.Config{Topic: "projects/p/topics/gmail", Subscription: "projects/p/subscriptions/pull"}
		runner.Reconcile(e.ctx, &psCfg)

		catchupTotal := func() int {
			t.Helper()
			rows, err := e.db.Catchups(e.ctx, e.sub.ID, time.Time{}, time.Now().Add(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			total := 0
			for _, r := range rows {
				total += r.Items
			}
			return total
		}

		// With push active, a new message arrives via Pub/Sub hint and counts as 0 fallback items.
		m1 := e.gmail.Add("t-push", []string{label}, time.Time{})
		eventually(t, "push event", func() bool { return slices.Equal(e.messageIDs(), []string{m1}) })
		if got := catchupTotal(); got != 0 {
			t.Fatalf("fallback catchup after push = %d, want 0", got)
		}

		// Stop push delivery and add 3 test messages (2 in one thread, 1 in another).
		e.gmail.PausePush(true)
		before, err := e.db.Cursor(e.ctx, e.sub.ID)
		if err != nil {
			t.Fatal(err)
		}
		m2 := e.gmail.Add("t-miss-1", []string{label}, time.Time{})
		m3 := e.gmail.Add("t-miss-1", []string{label}, time.Time{})
		m4 := e.gmail.Add("t-miss-2", []string{label}, time.Time{})

		// DryRun must not record events or catch-up counts.
		if p, err := e.d.DryRun(e.ctx, e.sub); err != nil || len(p.Events) != 2 {
			t.Fatalf("dry run = %+v, %v", p, err)
		}
		if got := catchupTotal(); got != 0 {
			t.Fatalf("dry run incremented catchup to %d", got)
		}

		// Periodic fallback poll catches all 3 items across 2 events.
		w := m.Worker("personal", "billing")
		if out, err := w.TickNow(e.ctx); err != nil || out.Events != 2 {
			t.Fatalf("fallback tick = %+v, %v", out, err)
		}
		if got := catchupTotal(); got != 3 {
			t.Fatalf("fallback catchup = %d, want 3", got)
		}

		// Empty fallback poll and replayed history must not inflate the catch-up count.
		if out, err := w.TickNow(e.ctx); err != nil || out.Events != 0 {
			t.Fatalf("idle fallback tick = %+v, %v", out, err)
		}
		if err := e.db.PutCursor(e.ctx, e.sub, before.Position, time.Now()); err != nil {
			t.Fatal(err)
		}
		if out, err := w.TickNow(e.ctx); err != nil || out.Events != 0 {
			t.Fatalf("replayed fallback tick = %+v, %v", out, err)
		}
		if got := catchupTotal(); got != 3 {
			t.Fatalf("catchup after replay = %d, want 3", got)
		}

		// Resuming push delivers m5 via hint without adding to fallback catch-up count.
		e.gmail.PausePush(false)
		m5 := e.gmail.Add("t-push-again", []string{label}, time.Time{})
		eventually(t, "resumed push event", func() bool { return slices.Equal(e.messageIDs(), []string{m1, m2, m3, m4, m5}) })
		if got := catchupTotal(); got != 3 {
			t.Fatalf("catchup after resumed push = %d, want 3", got)
		}
	})
}

func TestPollingOnlyModeDoesNotRecordFallbackCatchups(t *testing.T) {
	each(t, func(e *env) {
		e.tick(baseline)
		e.gmail.Add("t1", []string{label}, time.Time{})
		e.tick(events(1))
		rows, err := e.db.Catchups(e.ctx, e.sub.ID, time.Time{}, time.Now().Add(time.Hour))
		if err != nil || len(rows) != 0 {
			t.Fatalf("polling-only catchups = %+v, %v", rows, err)
		}
	})
}

func TestHintAccountIsolatesAccountsAndIdentities(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		gMe := fakegmail.New(t)
		gWork := fakegmail.New(t)
		gWork.Email = "work@example.com"

		subBilling := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L_bill", "t-bill")
		subSupport := storetest.Subscription(t, db, "personal", "support", "me@example.com", "L_supp", "t-supp")
		subWork := storetest.Subscription(t, db, "company", "work", "work@example.com", "L_work", "t-work")

		clients := map[string]*gmail.Client{"me@example.com": gMe.Client(), "work@example.com": gWork.Client()}
		gm := &gmail.Source{Client: func(a string) *gmail.Client { return clients[a] }, Store: db, ResyncSkew: time.Minute, MaxResyncPages: 10}
		d := &detector.Detector{Sources: map[string]source.Source{"gmail": gm}, Store: db, Log: quiet}
		m := &watch.Manager{
			FilterKeys: map[string]string{"gmail": "label"},
			Store:      db,
			Tick:       d.Tick,
			Poll:       time.Hour,
			Backoff:    watch.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
			Log:        quiet,
		}
		t.Cleanup(m.StopAll)
		m.Reload(ctx)
		for _, sub := range []subscription.Subscription{subBilling, subSupport, subWork} {
			eventually(t, "baseline "+sub.Key(), func() bool { c, _ := db.Cursor(ctx, sub.ID); return c != nil })
		}

		gMe.Add("t-b", []string{"L_bill"}, time.Time{})
		gMe.Add("t-s", []string{"L_supp"}, time.Time{})
		gWork.Add("t-w", []string{"L_work"}, time.Time{})

		if n := m.HintAccount("gmail", "nobody@example.com"); n != 0 {
			t.Fatalf("unknown account hinted %d workers", n)
		}
		if n := m.HintAccount("gmail", "ME@example.com"); n != 2 {
			t.Fatalf("me@example.com hinted %d workers, want 2", n)
		}
		eventually(t, "personal events", func() bool {
			eb, _ := db.Events(ctx, subBilling.ID)
			es, _ := db.Events(ctx, subSupport.ID)
			return len(eb) == 1 && len(es) == 1
		})
		// company:work was never hinted and its poll interval is 1h, so it has not ticked yet.
		if ew, err := db.Events(ctx, subWork.ID); err != nil || len(ew) != 0 {
			t.Fatalf("company:work was unexpectedly hinted: %+v, %v", ew, err)
		}
		_ = store.StatusShadow
	})
}
