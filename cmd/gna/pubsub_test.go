package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/fakepubsub"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

func TestGmailPubSubCommands(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()

		out := h.run(false, func(b *bytes.Buffer) error { return h.a.gmailPubSub(ctx, []string{"show"}, nil, b) })
		mustContain(t, out, "polling-only mode")

		sa := fakepubsub.ServiceAccountJSON(t, "gna-pull@test-proj.iam.gserviceaccount.com")
		for _, bad := range []struct {
			args []string
			in   string
		}{
			{[]string{"set", "--topic", "bad", "--subscription", "projects/p/subscriptions/s"}, sa},
			{[]string{"set", "--topic", "projects/p/topics/t", "--subscription", "bad"}, sa},
			{[]string{"set", "--topic", "projects/p/topics/t", "--subscription", "projects/p/subscriptions/s"}, "not json"},
			{[]string{"set", "--topic", "projects/p/topics/t", "--subscription", "projects/p/subscriptions/s"}, ""},
		} {
			h.run(true, func(b *bytes.Buffer) error {
				return h.a.gmailPubSub(ctx, bad.args, strings.NewReader(bad.in), b)
			})
		}

		out = h.run(false, func(b *bytes.Buffer) error {
			return h.a.gmailPubSub(ctx, []string{"set", "--topic", "projects/test-proj/topics/gna-gmail",
				"--subscription", "projects/test-proj/subscriptions/gna-pull"}, strings.NewReader(sa), b)
		})
		mustContain(t, out, "projects/test-proj/topics/gna-gmail", "projects/test-proj/subscriptions/gna-pull",
			"gna-pull@test-proj.iam.gserviceaccount.com")
		if strings.Contains(out, "PRIVATE KEY") {
			t.Fatalf("set leaked private key: %s", out)
		}

		out = h.run(false, func(b *bytes.Buffer) error { return h.a.gmailPubSub(ctx, []string{"show"}, nil, b) })
		mustContain(t, out, "projects/test-proj/topics/gna-gmail", "projects/test-proj/subscriptions/gna-pull",
			"gna-pull@test-proj.iam.gserviceaccount.com")
		if strings.Contains(out, "PRIVATE KEY") {
			t.Fatalf("show leaked private key: %s", out)
		}

		out = h.run(false, func(b *bytes.Buffer) error { return h.a.gmailPubSub(ctx, []string{"remove"}, nil, b) })
		mustContain(t, out, "polling-only mode")
		out = h.run(false, func(b *bytes.Buffer) error { return h.a.gmailPubSub(ctx, []string{"show"}, nil, b) })
		mustContain(t, out, "polling-only mode")
	})
}

func TestEndToEndWatchRenewalExpiryWarningAndFallbackPolling(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()

		ps := fakepubsub.New(t)
		ps.PollWait = 10 * time.Millisecond
		h.gmail.OnChange(ps.PublishGmail)

		now := time.Now().UTC().Truncate(time.Second)
		exp := now.Add(7 * 24 * time.Hour)
		h.gmail.SetWatchExpiration(exp)
		h.a.cfg.WatchRenewBefore = 48 * time.Hour
		h.a.cfg.WatchWarnBefore = 24 * time.Hour
		h.a.now = func() time.Time { return now }
		h.a.pubsubClient = func(context.Context, pubsub.Config) (*pubsub.Client, error) { return ps.Client(), nil }

		sa := fakepubsub.ServiceAccountJSON(t, "gna-pull@test-proj.iam.gserviceaccount.com")
		h.run(false, func(b *bytes.Buffer) error {
			return h.a.gmailPubSub(ctx, []string{"set", "--topic", "projects/test-proj/topics/gna-gmail",
				"--subscription", "projects/test-proj/subscriptions/gna-pull"}, strings.NewReader(sa), b)
		})

		s := h.serve()
		s.reload()

		// Baseline finishes on worker startup.
		deadline := time.Now().Add(3 * time.Second)
		for {
			if c, _ := h.a.db.Cursor(ctx, h.sub.ID); c != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for baseline")
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Reload registered Gmail watch for me@example.com with Label_billing.
		if calls := h.gmail.WatchCalls(); len(calls) != 1 || !slices.Equal(calls[0].LabelIds, []string{"Label_billing"}) {
			t.Fatalf("watch calls = %+v", calls)
		}
		statusOut := h.run(false, func(b *bytes.Buffer) error { return h.a.status(ctx, b) })
		mustContain(t, statusOut, "Watches:", "google:me@example.com", "ok", exp.Format(time.RFC3339))

		// Identity isolation: company sees neither personal's subscription nor watch.
		companyHealth := h.health("--identity", "company")
		if strings.Contains(companyHealth, "me@example.com") || strings.Contains(companyHealth, "billing") {
			t.Fatalf("company health leaked personal data:\n%s", companyHealth)
		}

		// Push working: message triggers immediate hint tick with 0 fallback catch-ups.
		m1 := h.gmail.Add("t-push", []string{"Label_billing"}, time.Time{})
		deadline = time.Now().Add(3 * time.Second)
		for {
			evs, _ := h.a.db.Events(ctx, h.sub.ID)
			if len(evs) == 1 && slices.Equal(evs[0].ItemIDs, []string{m1}) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for push-hinted event; events = %+v", evs)
			}
			time.Sleep(10 * time.Millisecond)
		}
		personalHealth := h.health("--identity", "personal")
		mustContain(t, personalHealth, "FALLBACK", "Watches:", "google:me@example.com", "ok")
		if rows, err := h.a.db.Catchups(ctx, h.sub.ID, time.Time{}, now.Add(time.Hour)); err != nil || len(rows) != 0 {
			t.Fatalf("push event counted as fallback: %+v, %v", rows, err)
		}

		// Stop push delivery: 3 test messages arrive and are caught by fallback poll.
		h.gmail.PausePush(true)
		h.gmail.Add("t-miss-a", []string{"Label_billing"}, time.Time{})
		h.gmail.Add("t-miss-a", []string{"Label_billing"}, time.Time{})
		h.gmail.Add("t-miss-b", []string{"Label_billing"}, time.Time{})

		// Dry run must leave fallback count and watch calls untouched.
		h.run(false, func(b *bytes.Buffer) error { return h.a.poll(ctx, []string{"--once", "--dry-run"}, b) })
		if len(h.gmail.WatchCalls()) != 1 {
			t.Fatalf("dry run called watch: %+v", h.gmail.WatchCalls())
		}

		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		// Advance clock slightly to ensure health window [from, to] covers the catch-up timestamp.
		now = time.Now().UTC().Add(time.Second)
		personalHealth = h.health("--identity", "personal")
		mustContain(t, personalHealth, "personal:billing", "  3\n")

		// Stop watch renewal and enter pre-expiry warning window (12h before expiry).
		h.gmail.FailWatch(403)
		now = exp.Add(-12 * time.Hour)
		s.reload()
		s.reload()

		noticesOut := h.run(false, func(b *bytes.Buffer) error {
			return h.a.notices(ctx, []string{"--identity", "personal"}, b)
		})
		mustContain(t, noticesOut, store.NoticeWatchExpiring, "google:me@example.com")
		if strings.Count(noticesOut, store.NoticeWatchExpiring) != 1 {
			t.Fatalf("duplicate watch_expiring notices:\n%s", noticesOut)
		}
		otherNotices := h.run(false, func(b *bytes.Buffer) error {
			return h.a.notices(ctx, []string{"--identity", "company"}, b)
		})
		if strings.Contains(otherNotices, store.NoticeWatchExpiring) {
			t.Fatalf("company notices leaked personal watch warning:\n%s", otherNotices)
		}
		mustContain(t, h.health("--identity", "personal"), "expiring", "HTTP 403")

		// Pass expiry: watch_expired fires once while fallback polling still catches new mail.
		now = exp.Add(time.Minute)
		s.reload()
		noticesOut = h.run(false, func(b *bytes.Buffer) error {
			return h.a.notices(ctx, []string{"--identity", "personal"}, b)
		})
		mustContain(t, noticesOut, store.NoticeWatchExpired)
		mustContain(t, h.run(false, func(b *bytes.Buffer) error { return h.a.status(ctx, b) }), "expired")

		h.gmail.Add("t-after-expiry", []string{"Label_billing"}, time.Time{})
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		rows, err := h.a.db.Catchups(ctx, h.sub.ID, time.Time{}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		total := 0
		for _, r := range rows {
			total += r.Items
		}
		if total != 4 {
			t.Fatalf("fallback catchup total = %d, want 4", total)
		}

		// Re-enable watch renewal: watch recovers to ok and clears last error.
		h.gmail.FailWatch(0)
		now = now.Add(time.Minute)
		recoveredExp := now.Add(7 * 24 * time.Hour)
		h.gmail.SetWatchExpiration(recoveredExp)
		s.reload()
		statusOut = h.run(false, func(b *bytes.Buffer) error { return h.a.status(ctx, b) })
		mustContain(t, statusOut, "google:me@example.com", "ok", recoveredExp.Format(time.RFC3339))
		if strings.Contains(statusOut, "HTTP 403") {
			t.Fatalf("recovered status still shows error:\n%s", statusOut)
		}
	})
}

// configurePubSub stores Pub/Sub settings and serves them from ps.
func (h *harness) configurePubSub(ps *fakepubsub.Server) {
	h.t.Helper()
	h.a.pubsubClient = func(context.Context, pubsub.Config) (*pubsub.Client, error) { return ps.Client(), nil }
	sa := fakepubsub.ServiceAccountJSON(h.t, "gna-pull@test-proj.iam.gserviceaccount.com")
	h.run(false, func(b *bytes.Buffer) error {
		return h.a.gmailPubSub(h.t.Context(), []string{"set", "--topic", "projects/test-proj/topics/gna-gmail",
			"--subscription", "projects/test-proj/subscriptions/gna-pull"}, strings.NewReader(sa), b)
	})
}

func TestFailedWatchIsRetriedAtGrowingIntervals(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		h.a.cfg.BackoffBase, h.a.cfg.BackoffMax = time.Minute, 5*time.Minute
		now := time.Now().UTC().Truncate(time.Second)
		h.a.now = func() time.Time { return now }
		h.configurePubSub(fakepubsub.New(t))
		h.gmail.FailWatch(403)

		s := h.serve()
		var at []int
		for minute := range 30 {
			before := h.gmail.WatchAttempts()
			s.reload()
			if h.gmail.WatchAttempts() > before {
				at = append(at, minute)
			}
			now = now.Add(time.Minute)
		}
		// Waits of 1, 2, 4, 5, 5... minutes, each up to a fifth longer.
		if len(at) < 6 || len(at) > 9 || at[1] > 2 {
			t.Fatalf("attempts at minutes %v of 30", at)
		}

		h.gmail.FailWatch(0)
		now = now.Add(6 * time.Minute)
		s.reload()
		if len(h.gmail.WatchCalls()) != 1 {
			t.Fatal("not registered once Gmail accepts it")
		}
	})
}

// While one registration hangs, reloads still start new subscriptions.
func TestHungWatchDoesNotHoldUpReload(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		var watches atomic.Int32
		release := make(chan struct{})
		target, _ := url.Parse(h.gmail.URL)
		proxy := httputil.NewSingleHostReverseProxy(target)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/watch") {
				watches.Add(1)
				<-release
			}
			proxy.ServeHTTP(w, r)
		}))
		t.Cleanup(srv.Close)
		t.Cleanup(sync.OnceFunc(func() { close(release) }))
		h.a.gmailURL = srv.URL
		h.configurePubSub(fakepubsub.New(t))

		s := h.serve()
		reload := func() {
			t.Helper()
			done := make(chan struct{})
			go func() { s.m.Reload(t.Context()); close(done) }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("reload waits for the hung registration")
			}
		}
		reload()
		for start := time.Now(); watches.Load() == 0; time.Sleep(5 * time.Millisecond) {
			if time.Since(start) > 3*time.Second {
				t.Fatal("no registration")
			}
		}
		storetest.Subscription(t, h.a.db, "personal", "later", "me@example.com", "Label_later", "gmail-later")
		reload()
		if s.m.Worker("personal", "later") == nil {
			t.Fatal("new subscription not started")
		}
		if n := watches.Load(); n != 1 {
			t.Fatalf("%d registrations at once", n)
		}
	})
}

func TestPersistentPushFailureLeavesOneNoticePerAccount(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		ctx := t.Context()
		if _, err := h.a.db.PutConnector(ctx, "company", connector.KindGoogle, "work@example.com",
			[]string{gmail.ScopeMetadata}, oauth.Grant{RefreshToken: h.gmail.RefreshToken}); err != nil {
			t.Fatal(err)
		}
		storetest.Subscription(t, h.a.db, "company", "inbox", "work@example.com", "INBOX", "gmail-inbox")
		ps := fakepubsub.New(t)
		ps.PollWait = 5 * time.Millisecond
		ps.FailPull(403)
		h.configurePubSub(ps)

		// settle reloads for a while and returns each identity's push_failed notices.
		settle := func(s *serving) (personal, company int) {
			t.Helper()
			for range 15 {
				s.reload()
				time.Sleep(10 * time.Millisecond)
			}
			count := func(identity, account string) int {
				out := h.run(false, func(b *bytes.Buffer) error {
					return h.a.notices(ctx, []string{"--identity", identity}, b)
				})
				if n := strings.Count(out, store.NoticePushFailed); n != strings.Count(out, "google:"+account) {
					t.Fatalf("%s notices:\n%s", identity, out)
				} else {
					return n
				}
				return 0
			}
			return count("personal", "me@example.com"), count("company", "work@example.com")
		}
		want := func(what string, s *serving, n int) {
			t.Helper()
			if p, c := settle(s); p != n || c != n {
				t.Fatalf("%s: %d and %d notices, want %d each", what, p, c, n)
			}
		}

		h.a.db.OutageAfter = time.Hour
		s := h.serve()
		want("a short failure", s, 0)
		h.a.db.OutageAfter = 50 * time.Millisecond
		want("a long failure", s, 1)
		s.m.StopAll()
		s = h.serve()
		want("after a restart", s, 1)

		ps.FailPull(0)
		want("working again", s, 1)
		ps.FailPull(403)
		want("a second failure", s, 2)
		s.m.StopAll()

		// A client that cannot even start is a failure too.
		ps.FailPull(0)
		s = h.serve()
		want("working again", s, 2)
		s.m.StopAll()
		h.a.pubsubClient = func(context.Context, pubsub.Config) (*pubsub.Client, error) { return nil, errors.New("bad key") }
		s = h.serve()
		want("no client", s, 3)
	})
}

// A registration that Gmail accepts after the settings are gone must not stay on record.
func TestRemovedPubSubLeavesNoWatch(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		h.configurePubSub(fakepubsub.New(t))
		s := h.serve()
		s.reload()
		w, err := h.a.db.GmailWatch(t.Context(), h.sub.ConnectorID)
		if err != nil || w == nil {
			t.Fatal(w, err)
		}
		h.run(false, func(b *bytes.Buffer) error { return h.a.gmailPubSub(t.Context(), []string{"remove"}, nil, b) })
		if err := h.a.db.SaveGmailWatch(t.Context(), w.ConnectorID, w.Topic, w.LabelIDs, "1", w.ExpiresAt, time.Now(), true); err != nil {
			t.Fatal(err)
		}
		s.reload()
		if w, err := h.a.db.GmailWatch(t.Context(), h.sub.ConnectorID); err != nil || w != nil {
			t.Fatalf("watch %+v, %v", w, err)
		}
	})
}

// A recovery between two reloads still ends the failure, so the next one is reported.
func TestPushNoticeAfterAShortRecovery(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		h.configurePubSub(fakepubsub.New(t))
		h.serve().reload()
		accounts := []gmail.WatchAccount{{ConnectorID: h.sub.ConnectorID}}
		now := time.Now()
		for _, tc := range []struct {
			what              string
			workedAt, failing time.Time
			want              int
		}{
			{"first failure", time.Time{}, now.Add(-time.Hour), 1},
			{"restarted", time.Time{}, now.Add(-30 * time.Minute), 1},
			{"worked before the notice", now.Add(-2 * time.Hour), now.Add(-time.Hour), 1},
			{"worked since the notice", now.Add(time.Minute), now.Add(-20 * time.Minute), 2},
		} {
			h.a.noticePushFailure(t.Context(), pubsub.Health{WorkedAt: tc.workedAt, FailingSince: tc.failing,
				Err: errors.New("HTTP 502 \xff\xfe\x00")}, accounts)
			notices, err := h.a.db.Notices(t.Context())
			if err != nil || len(notices) != tc.want {
				t.Fatalf("%s: %d notices, %v; want %d", tc.what, len(notices), err, tc.want)
			}
		}
	})
}

// Between `gmail pubsub set` and the first registration there is no watch yet.
func TestStatusWithPubSubAndNoWatchIsNotPollingOnly(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		status := func() string {
			return h.run(false, func(b *bytes.Buffer) error { return h.a.status(t.Context(), b) })
		}
		mustContain(t, status(), "polling-only mode")
		h.configurePubSub(fakepubsub.New(t))
		out := status()
		mustContain(t, out, "No Gmail watches yet")
		if strings.Contains(out, "polling-only") {
			t.Fatalf("status with Pub/Sub configured:\n%s", out)
		}
	})
}
