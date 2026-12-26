package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/fakepubsub"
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
