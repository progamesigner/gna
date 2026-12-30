package main

import (
	"bytes"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/config"
	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

type harness struct {
	t     *testing.T
	dsn   string
	a     *app
	gmail *fakegmail.Server
	sub   subscription.Subscription
}

// newHarness is an app on a fresh database with one authorized account behind a fake
// Gmail and one active subscription, personal:billing.
func newHarness(t *testing.T, dsn string) *harness {
	g := fakegmail.New(t)
	db := storetest.Open(t, dsn)
	a := &app{
		cfg: config.Config{PollInterval: time.Hour, ReloadInterval: time.Hour, ResyncSkew: time.Minute,
			BackoffBase: time.Millisecond, BackoffMax: time.Millisecond},
		db:       db,
		google:   &connector.Google{Store: db, HTTP: g.Server.Client(), TokenURL: g.URL + "/token", UserInfoURL: g.URL + "/userinfo"},
		log:      storetest.Quiet,
		gmailURL: g.URL,
	}
	if err := a.google.SetClient(t.Context(), oauth.Client{ID: "cid", Secret: "csecret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.PutConnector(t.Context(), "personal", connector.KindGoogle, "me@example.com",
		[]string{gmail.ScopeMetadata}, oauth.Grant{RefreshToken: g.RefreshToken}); err != nil {
		t.Fatal(err)
	}
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "Label_billing", "gmail-billing")
	return &harness{t: t, dsn: dsn, a: a, gmail: g, sub: sub}
}

// run calls one command and returns its output, failing the test on an unexpected error.
func (h *harness) run(wantErr bool, f func(*bytes.Buffer) error) string {
	h.t.Helper()
	var out bytes.Buffer
	if err := f(&out); (err != nil) != wantErr {
		h.t.Fatalf("err = %v, want error %v; output:\n%s", err, wantErr, out.String())
	}
	return out.String()
}

func mustContain(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Fatalf("output lacks %q:\n%s", w, got)
		}
	}
}

// Check and a dry run from the command line, around one real tick: the dry run never
// moves the cursor, records an event or reaches the sink.
func TestCheckAndDryRun(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()
		db := h.a.db
		if _, err := db.PutConnector(ctx, "company", connector.KindGoogle, "work@example.com", nil, oauth.Grant{RefreshToken: "x"}); err != nil {
			t.Fatal(err)
		}
		storetest.Subscription(t, db, "company", "work", "work@example.com", "L", "gmail-work")
		if _, err := db.RemoveConnector(ctx, "google:work@example.com"); err != nil {
			t.Fatal(err)
		}
		out := h.run(true, func(b *bytes.Buffer) error { return h.a.subscriptionCheck(ctx, b) })
		mustContain(t, out, "ok", "personal:billing", "shadow (no sink for this identity and trigger)",
			"paused", "company:work", "google:work@example.com is removed")
		if err := db.PutSink(ctx, "personal", "gmail-billing", "huginn", "https://huginn.example", "tok"); err != nil {
			t.Fatal(err)
		}
		r, _ := db.SubscriptionBySlug(ctx, "company", "work")
		r.Status = subscription.StatusDisabled
		if _, err := db.UpdateSubscription(ctx, r); err != nil {
			t.Fatal(err)
		}
		out = h.run(false, func(b *bytes.Buffer) error { return h.a.subscriptionCheck(ctx, b) })
		mustContain(t, out, "huginn https://huginn.example")

		dry := func() string {
			return h.run(false, func(b *bytes.Buffer) error { return h.a.poll(ctx, []string{"--once", "--dry-run"}, b) })
		}
		mustContain(t, dry(), "no cursor yet", "no cursor moved")
		if cur, _ := db.Cursor(ctx, h.sub.ID); cur != nil {
			t.Fatalf("dry run stored a cursor: %+v", cur)
		}
		h.run(true, func(b *bytes.Buffer) error { return h.a.poll(ctx, []string{"--once"}, b) })

		_, d := h.a.pipeline()
		if _, err := d.Tick(ctx, h.sub); err != nil {
			t.Fatal(err)
		}
		before, _ := db.Cursor(ctx, h.sub.ID)
		h.gmail.Add("thread-a", []string{"Label_billing"}, time.Time{})
		mustContain(t, dry(), "1 event(s) would be recorded", "pending gmail-billing object=thread-a")
		if after, _ := db.Cursor(ctx, h.sub.ID); after.Position != before.Position {
			t.Fatalf("dry run moved the cursor %s -> %s", before.Position, after.Position)
		}
		if got, _ := db.Events(ctx, h.sub.ID); len(got) != 0 {
			t.Fatalf("dry run recorded %+v", got)
		}
		if ns, _ := db.Notices(ctx); len(ns) != 0 {
			t.Fatalf("dry run left notices %+v", ns)
		}
	})
}

// The read-only views show what one real tick recorded, filtered as asked.
func TestStatusEventsAndNotices(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()
		_, d := h.a.pipeline()
		if _, err := d.Tick(ctx, h.sub); err != nil {
			t.Fatal(err)
		}
		h.gmail.Add("thread-a", []string{"Label_billing"}, time.Time{})
		if out, err := d.Tick(ctx, h.sub); err != nil || out.Events != 1 {
			t.Fatalf("tick = %+v, %v", out, err)
		}
		if err := h.a.db.Notice(ctx, store.Notice{Kind: store.NoticeCursorExpired, SubscriptionID: h.sub.ID,
			Detail: "history 1 expired;\nresyncing"}); err != nil {
			t.Fatal(err)
		}
		out := h.run(false, func(b *bytes.Buffer) error { return h.a.status(ctx, b) })
		mustContain(t, out, "personal:billing", "active", "google:me@example.com", `{"label":"Label_billing"}`,
			"No sinks", "1 active")
		out = h.run(false, func(b *bytes.Buffer) error {
			return h.a.events(ctx, []string{"--identity", "personal", "--subscription", "billing", "--status", "shadow", "--limit", "5"}, b)
		})
		mustContain(t, out, "personal:billing", "shadow", "gmail-billing", "thread-a")
		for _, args := range [][]string{{"--identity", "company"}, {"--status", "delivered"}, {"--subscription", "other"}} {
			out = h.run(false, func(b *bytes.Buffer) error { return h.a.events(ctx, args, b) })
			if strings.Contains(out, "thread-a") {
				t.Fatalf("%v ignored:\n%s", args, out)
			}
		}
		h.run(true, func(b *bytes.Buffer) error { return h.a.events(ctx, []string{"--limit", "0"}, b) })
		out = h.run(false, func(b *bytes.Buffer) error {
			return h.a.notices(ctx, []string{"--identity", "personal", "--limit", "1"}, b)
		})
		mustContain(t, out, "cursor_expired", "billing", "history 1 expired; resyncing")
		out = h.run(false, func(b *bytes.Buffer) error { return h.a.notices(ctx, []string{"--identity", "company"}, b) })
		if strings.Contains(out, "cursor_expired") {
			t.Fatalf("identity filter ignored:\n%s", out)
		}
	})
}

func TestGmailLabelsListsTheAccountsLabels(t *testing.T) {
	h := newHarness(t, filepath.Join(t.TempDir(), "gna.db"))
	h.gmail.Labels["Label_billing"] = "Billing"
	out := h.run(false, func(b *bytes.Buffer) error {
		return h.a.gmailLabels(t.Context(), []string{"--account", "ME@example.com"}, b)
	})
	mustContain(t, out, "Label_billing", "Billing", "user", "INBOX", "system")
	h.run(true, func(b *bytes.Buffer) error {
		return h.a.gmailLabels(t.Context(), []string{"--account", "other@example.com"}, b)
	})
	h.run(true, func(b *bytes.Buffer) error { return h.a.gmailLabels(t.Context(), nil, b) })
}

func TestRetryOnlyOwnFailedEvent(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()
		for _, status := range []string{"shadow", "pending", "failed"} {
			ev, err := h.a.db.Record(ctx, h.sub, []store.Change{{Object: status, Item: status}}, "1000", time.Now(), status)
			if err != nil {
				t.Fatal(err)
			}
			args := []string{"--identity", "company", "--id", strconv.FormatInt(ev[0].ID, 10)}
			retry := func(b *bytes.Buffer) error { return h.a.retryEvent(ctx, args, b) }
			h.run(true, retry)
			args[1] = "personal"
			h.run(status != "failed", retry)
			h.run(true, retry)
		}
		_, d := h.a.pipeline()
		if _, err := d.Tick(ctx, h.sub); err != nil {
			t.Fatal(err)
		}
		got, err := h.a.db.Events(ctx, h.sub.ID)
		if err != nil || len(got) != 3 || got[0].Status != "shadow" || got[2].Status != "pending" || got[2].Attempts != 0 {
			t.Fatalf("events %+v, %v", got, err)
		}
	})
}
