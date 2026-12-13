package watch_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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

var valid = map[string]string{"id": "billing", "source": "gmail", "account": account, "label": "Label_billing", "trigger": "gmail-billing"}

func note(fields map[string]string) string {
	var b strings.Builder
	b.WriteString("---\n")
	for _, k := range []string{"id", "source", "account", "label", "trigger", "enabled"} {
		if v, ok := fields[k]; ok {
			b.WriteString(k + ": " + v + "\n")
		}
	}
	return b.String() + "---\n"
}

func with(key, value string) map[string]string {
	m := map[string]string{}
	for k, v := range valid {
		m[k] = v
	}
	if value == "" {
		delete(m, key)
	} else {
		m[key] = value
	}
	return m
}

type fixture struct {
	t   *testing.T
	ctx context.Context
	dir string
	db  *store.Store
	m   *watch.Manager
	// unavailable, when set, is why the account cannot be read (e.g. a revoked connector).
	unavailable atomic.Pointer[error]
}

// The tick only takes a baseline, which is enough to see that a worker runs.
func newFixture(t *testing.T) *fixture {
	dir := t.TempDir()
	db := storetest.Open(t, filepath.Join(t.TempDir(), "gna.db"))
	f := &fixture{t: t, ctx: t.Context(), dir: dir, db: db}
	tick := func(ctx context.Context, sub subscription.Subscription) (detector.Outcome, error) {
		if c, _ := db.Cursor(ctx, sub.Identity, sub.ID); c.Matches(sub) {
			return detector.Outcome{}, nil
		}
		return detector.Outcome{Baseline: true}, db.PutCursor(ctx, sub, "1000", time.Now())
	}
	f.m = &watch.Manager{
		Source: subscription.Directory{Path: dir, Identity: "personal"}, FilterKeys: map[string]string{"gmail": "label"},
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
	return f
}

func (f *fixture) write(name string, fields map[string]string) {
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(note(fields)), 0o600); err != nil {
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

func (f *fixture) waitCursor(label string) {
	f.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		c, _ := f.db.Cursor(f.ctx, "personal", "billing")
		if c != nil && c.Filter == label {
			return
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("no cursor with label %s", label)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (f *fixture) notices() []store.Notice {
	n, err := f.db.Notices(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	return n
}

func TestValidFileStartsAWorker(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")
	if f.m.Worker("personal", "billing") == nil || !f.m.Hint("personal", "billing") {
		t.Fatal("worker not running")
	}
}

func TestMalformedFileIsDroppedAtOnceWithOneNotice(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")

	f.write("billing.md", with("trigger", ""))
	f.reload()
	if f.m.Worker("personal", "billing") != nil {
		t.Fatal("worker still running")
	}
	if c, _ := f.db.Cursor(f.ctx, "personal", "billing"); c != nil {
		t.Fatal("cursor kept")
	}
	// Reloading with the same problem does not repeat the notice.
	f.reload()
	n := f.notices()
	if len(n) != 1 || n[0] != (store.Notice{Identity: "personal", Kind: "subscription_invalid", Subject: "billing.md", Detail: "missing trigger"}) {
		t.Fatalf("notices = %+v", n)
	}
}

func TestDeletedFileIsDroppedWithANotice(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")

	if err := os.Remove(filepath.Join(f.dir, "billing.md")); err != nil {
		t.Fatal(err)
	}
	f.reload()
	n := f.notices()
	if f.m.Worker("personal", "billing") != nil || len(n) != 1 || n[0].Kind != "subscription_dropped" || n[0].Subject != "billing.md" {
		t.Fatalf("notices = %+v", n)
	}
}

func TestTickNowOnAStoppedWorkerReturns(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	w := f.m.Worker("personal", "billing")
	w.Stop()
	if _, err := w.TickNow(f.ctx); err == nil {
		t.Fatal("want an error from a stopped worker")
	}
}

func TestDisabledSubscriptionStops(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.write("billing.md", with("enabled", "false"))
	f.reload()
	if f.m.Worker("personal", "billing") != nil {
		t.Fatal("worker still running")
	}
}

func TestDuplicateIDsAreBothDropped(t *testing.T) {
	f := newFixture(t)
	f.write("a.md", valid)
	f.write("b.md", valid)
	f.reload()
	n := f.notices()
	if len(n) != 2 || n[0].Subject != "a.md" || n[1].Subject != "b.md" || n[0].Detail != "duplicate id billing" {
		t.Fatalf("notices = %+v", n)
	}
}

func TestSourceOutagePausesUntilACompleteReload(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")
	if err := os.RemoveAll(f.dir); err != nil {
		t.Fatal(err)
	}
	f.reload()
	f.reload()
	if c, err := f.db.Cursor(f.ctx, "personal", "billing"); err != nil || c == nil {
		t.Fatalf("lost cursor during outage: %v, %v", c, err)
	}
	if n := f.notices(); len(n) != 1 || n[0].Subject != "source" {
		t.Fatalf("notices = %+v", n)
	}
	if err := os.Mkdir(f.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f.reload()
	if c, err := f.db.Cursor(f.ctx, "personal", "billing"); err != nil || c != nil {
		t.Fatalf("cursor after confirmed deletion: %v, %v", c, err)
	}
}

func TestChangedSubscriptionRestartsWithFreshBaseline(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")
	f.write("billing.md", with("label", "Label_other"))
	f.reload("billing")
	f.waitCursor("Label_other")
}

func TestUnavailableAccountPausesAndKeepsTheCursor(t *testing.T) {
	f := newFixture(t)
	f.write("billing.md", valid)
	f.reload("billing")
	f.waitCursor("Label_billing")

	revoked := errors.New("connector google:me@example.com is revoked")
	f.unavailable.Store(&revoked)
	f.reload()
	f.reload()
	if f.m.Worker("personal", "billing") != nil {
		t.Fatal("worker still running")
	}
	if c, _ := f.db.Cursor(f.ctx, "personal", "billing"); c == nil {
		t.Fatal("a paused subscription must keep its cursor to catch up later")
	}
	n := f.notices()
	if len(n) != 1 || n[0] != (store.Notice{Identity: "personal", Kind: "subscription_paused", Subject: "billing", Detail: revoked.Error()}) {
		t.Fatalf("notices = %+v", n)
	}

	f.unavailable.Store(nil)
	f.reload("billing")
}

func TestForeignConnectorPausesSubscriptionWithoutTicking(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		if _, err := db.PutConnector(ctx, "company", "google", account, []string{gmail.ScopeMetadata}, struct{}{}); err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "billing.md"), []byte(note(valid)), 0o600); err != nil {
			t.Fatal(err)
		}
		google := &connector.Google{Store: db}
		var ticks atomic.Int64
		m := &watch.Manager{
			Source:     subscription.Directory{Path: dir, Identity: "personal"},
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
			t.Fatal("foreign subscription started a worker")
		}
		notices, err := db.Notices(ctx)
		if err != nil || len(notices) != 1 || notices[0].Identity != "personal" || notices[0].Kind != "subscription_paused" ||
			!strings.Contains(notices[0].Detail, "personal") || !strings.Contains(notices[0].Detail, "company") {
			t.Fatalf("notices = %+v, %v", notices, err)
		}
	})
}
