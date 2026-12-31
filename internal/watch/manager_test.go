package watch_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

const account = "me@example.com"

var quiet = storetest.Quiet

type fixture struct {
	t   *testing.T
	ctx context.Context
	db  *store.Store
	dsn string
	m   *watch.Manager
	sub subscription.Subscription
	// unavailable, when set, is why the account cannot be read (e.g. a revoked connector).
	unavailable atomic.Pointer[error]
}

// The tick only takes a baseline, which is enough to see that a worker runs.
func newFixture(t *testing.T) *fixture {
	dsn := storetest.DSN(t)
	db := storetest.Open(t, dsn)
	f := &fixture{t: t, ctx: t.Context(), db: db, dsn: dsn}
	tick := func(ctx context.Context, sub subscription.Subscription) (detector.Outcome, error) {
		if c, _ := db.Cursor(ctx, sub.ID); c.Matches(sub) {
			return detector.Outcome{}, nil
		}
		return detector.Outcome{Baseline: true}, db.PutCursor(ctx, sub, "1000", time.Now())
	}
	f.m = &watch.Manager{
		FilterKeys: map[string]string{"gmail": "label"},
		Check: func(context.Context, subscription.Subscription) error {
			if err := f.unavailable.Load(); err != nil {
				return *err
			}
			return nil
		},
		Store: db, Tick: tick,
		Poll: time.Hour, Backoff: watch.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}, Log: quiet,
	}
	t.Cleanup(f.m.StopAll)
	f.sub = storetest.Subscription(t, db, "personal", "billing", account, "Label_billing", "gmail-billing")
	return f
}

// update changes the billing subscription the way `gna subscription update` would.
func (f *fixture) update(change func(*store.SubscriptionRecord)) {
	f.t.Helper()
	r, err := f.db.SubscriptionBySlug(f.ctx, "personal", "billing")
	if err != nil {
		f.t.Fatal(err)
	}
	change(&r)
	if _, err := f.db.UpdateSubscription(f.ctx, r); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) reload(want ...string) {
	f.t.Helper()
	for i := range want {
		want[i] = "personal:" + want[i]
	}
	if got := f.m.Reload(f.ctx); !slices.Equal(got, want) && !(len(got) == 0 && len(want) == 0) {
		f.t.Fatalf("running = %v, want %v", got, want)
	}
}

// waitCursor waits for a cursor made under the subscription's current spec.
func (f *fixture) waitCursor() {
	f.t.Helper()
	r, err := f.db.SubscriptionBySlug(f.ctx, "personal", "billing")
	if err != nil {
		f.t.Fatal(err)
	}
	sub, err := r.Subscription("label")
	if err != nil {
		f.t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if c, _ := f.db.Cursor(f.ctx, sub.ID); c.Matches(sub) {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("no cursor for spec %s", r.Spec)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *fixture) notices() []store.Notice {
	n, err := f.db.Notices(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	for i := range n {
		n[i].At = time.Time{}
	}
	return n
}

func TestActiveSubscriptionStartsAWorker(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	f.waitCursor()
	if f.m.Worker("personal", "billing") == nil {
		t.Fatal("worker not running")
	}
}

func TestTickNowOnAStoppedWorkerReturns(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	w := f.m.Worker("personal", "billing")
	w.Stop()
	if _, err := w.TickNow(f.ctx); err == nil {
		t.Fatal("want an error from a stopped worker")
	}
}

func TestDisabledAndArchivedSubscriptionsStop(t *testing.T) {
	for _, status := range []string{subscription.StatusDisabled, subscription.StatusArchived} {
		t.Run(status, func(t *testing.T) {
			f := newFixture(t)
			f.reload("billing")
			f.waitCursor()
			f.update(func(r *store.SubscriptionRecord) { r.Status = status })
			f.reload()
			if f.m.Worker("personal", "billing") != nil {
				t.Fatal("worker still running")
			}
			if c, _ := f.db.Cursor(f.ctx, f.sub.ID); c != nil {
				t.Fatal("cursor kept")
			}
			if n := f.notices(); len(n) != 0 {
				t.Fatalf("notices = %+v", n)
			}
		})
	}
}

// A database that cannot be read must not stop anything or touch a cursor.
func TestUnreadableDatabaseKeepsWorkers(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	f.waitCursor()
	gone, cancel := context.WithCancel(f.ctx)
	cancel()
	if got := f.m.Reload(gone); !slices.Equal(got, []string{"personal:billing"}) {
		t.Fatalf("running = %v", got)
	}
	if f.m.Worker("personal", "billing") == nil {
		t.Fatal("worker stopped")
	}
	if c, _ := f.db.Cursor(f.ctx, f.sub.ID); c == nil {
		t.Fatal("cursor lost")
	}
}

// The connection can also drop after the subscriptions were read, before the connector is.
func TestUnreadableConnectorKeepsWorkers(t *testing.T) {
	f := newFixture(t)
	google := &connector.Google{Store: f.db}
	down := false
	f.m.Check = func(ctx context.Context, sub subscription.Subscription) error {
		if down {
			gone, cancel := context.WithCancel(ctx)
			cancel()
			ctx = gone
		}
		return google.Check(ctx, sub.Identity, sub.Account, []string{gmail.ScopeMetadata})
	}
	f.reload("billing")
	f.waitCursor()
	down = true
	f.reload("billing")
	if n := f.notices(); len(n) != 0 {
		t.Fatalf("notices = %+v", n)
	}
}

func TestChangedSubscriptionRestartsWithFreshBaseline(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	f.waitCursor()
	f.update(func(r *store.SubscriptionRecord) { r.Spec, _ = subscription.EncodeSpec("label", "Label_other") })
	f.reload("billing")
	f.waitCursor()
}

// A spec this build cannot read pauses with a notice, like any other reason it cannot run.
func TestUnreadableSpecPauses(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	f.waitCursor()
	f.update(func(r *store.SubscriptionRecord) { r.Spec = []byte(`{"folder":"x"}`) })
	f.reload()
	f.reload()
	n := f.notices()
	if f.m.Worker("personal", "billing") != nil || len(n) != 1 || n[0].Kind != store.NoticeSubscriptionPaused || n[0].Subject != "billing" {
		t.Fatalf("notices = %+v", n)
	}
}

func TestUnavailableAccountPausesAndKeepsTheCursor(t *testing.T) {
	f := newFixture(t)
	f.reload("billing")
	f.waitCursor()

	revoked := errors.New("connector google:me@example.com is revoked")
	f.unavailable.Store(&revoked)
	raw, err := sql.Open("pgx", f.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, rename := range []string{"notice RENAME TO gone", "gone RENAME TO notice"} {
		if _, err := raw.Exec("ALTER TABLE " + rename); err != nil {
			t.Fatal(err)
		}
		f.reload() // the first cannot store the notice, so the next has to
	}
	f.reload()
	f.reload()
	if f.m.Worker("personal", "billing") != nil {
		t.Fatal("worker still running")
	}
	if c, _ := f.db.Cursor(f.ctx, f.sub.ID); c == nil {
		t.Fatal("a paused subscription must keep its cursor to catch up later")
	}
	n := f.notices()
	if len(n) != 1 || n[0] != (store.Notice{Kind: store.NoticeSubscriptionPaused, SubscriptionID: f.sub.ID,
		Detail: revoked.Error(), Identity: "personal", Subject: "billing"}) {
		t.Fatalf("notices = %+v", n)
	}

	f.unavailable.Store(nil)
	f.reload("billing")
}

func TestRemovedConnectorPausesSubscriptionWithoutTicking(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	storetest.Subscription(t, db, "personal", "billing", account, "L", "t")
	if _, err := db.RemoveConnector(ctx, store.ConnectorRef("google", account)); err != nil {
		t.Fatal(err)
	}
	google := &connector.Google{Store: db}
	var ticks atomic.Int64
	m := &watch.Manager{
		FilterKeys: map[string]string{"gmail": "label"}, Store: db, Log: quiet,
		Check: func(ctx context.Context, sub subscription.Subscription) error {
			return google.Check(ctx, sub.Identity, sub.Account, []string{gmail.ScopeMetadata})
		},
		Tick: func(context.Context, subscription.Subscription) (detector.Outcome, error) {
			ticks.Add(1)
			return detector.Outcome{}, nil
		},
		Poll: time.Hour,
	}
	defer m.StopAll()
	for range 2 {
		if running := m.Reload(ctx); len(running) != 0 {
			t.Fatalf("running = %v", running)
		}
	}
	if m.Worker("personal", "billing") != nil || ticks.Load() != 0 {
		t.Fatal("subscription without a connector started a worker")
	}
	notices, err := db.Notices(ctx)
	if err != nil || len(notices) != 1 || notices[0].Identity != "personal" || notices[0].Kind != store.NoticeSubscriptionPaused ||
		!strings.Contains(notices[0].Detail, "removed") {
		t.Fatalf("notices = %+v, %v", notices, err)
	}
}
