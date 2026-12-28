package main

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

// serving is a manager over the harness's real pipeline, as one run of serve.
type serving struct {
	*harness
	m       *watch.Manager
	watches *gmail.WatchKeeper // another pipeline replaces the app's
}

func (h *harness) serve() *serving {
	m, _ := h.a.pipeline()
	h.t.Cleanup(m.StopAll)
	return &serving{h, m, h.a.watches}
}

// reload reloads once and waits for the watch registrations it started.
func (s *serving) reload() {
	s.m.Reload(s.t.Context())
	s.watches.Wait()
}

// tick polls once and returns the error, if any.
func (s *serving) tick() error {
	s.t.Helper()
	w := s.m.Worker("personal", "billing")
	if w == nil {
		s.t.Fatal("no worker")
	}
	_, err := w.TickNow(s.t.Context())
	return err
}

// lastSync moves the last successful poll into the past.
func (h *harness) lastSync(ago time.Duration) {
	h.t.Helper()
	synced := time.Now().Add(-ago)
	if c, err := h.a.db.Cursor(h.t.Context(), h.sub.ID); err != nil {
		h.t.Fatal(err)
	} else if c != nil {
		storetest.Backdate(h.t, h.dsn, h.sub.ID, synced)
	} else if err := h.a.db.PutCursor(h.t.Context(), h.sub, "1000", synced); err != nil {
		h.t.Fatal(err)
	}
}

// outage returns the only outage, failing unless its causes match.
func (h *harness) outage(open bool, causes ...string) store.Outage {
	h.t.Helper()
	got := h.outages()
	if len(got) != 1 || got[0].EndedAt.IsZero() != open || !slices.Equal(got[0].Causes, causes) {
		h.t.Fatalf("outages = %+v, want one, open %v, %v", got, open, causes)
	}
	return got[0]
}

func (h *harness) outages() []store.Outage {
	h.t.Helper()
	got, err := h.a.db.Outages(h.t.Context(), h.sub.ID, time.Now().Add(-240*time.Hour), time.Now().Add(time.Hour))
	if err != nil {
		h.t.Fatal(err)
	}
	return got
}

func (h *harness) health(args ...string) string {
	return h.run(false, func(out *bytes.Buffer) error { return h.a.health(h.t.Context(), args, out) })
}

func TestRevokedAccessIsOneOutageAcrossARestart(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		granted := h.gmail.RefreshToken
		h.gmail.RefreshToken = "another"
		h.a.google.Tokens("me@example.com").Invalidate()
		if err := s.tick(); err == nil {
			t.Fatal("a revoked account was read")
		}
		s.reload() // pauses the subscription
		if got := h.outages(); len(got) != 0 {
			t.Fatalf("too early: %+v", got)
		}
		h.lastSync(11 * time.Minute)
		s.reload()
		s.reload()
		first := h.outage(true, store.CauseAccessRevoked)

		s.m.StopAll()
		s = h.serve()
		s.reload()
		s.reload()
		if again := h.outage(true, store.CauseAccessRevoked); !again.StartedAt.Equal(first.StartedAt) {
			t.Fatalf("outage moved: %+v, %+v", first, again)
		}
		if out := h.health(); !strings.Contains(out, "failing") || !strings.Contains(out, "access_revoked") || !strings.Contains(out, "open") {
			t.Fatalf("health = %s", out)
		}

		h.gmail.RefreshToken = granted
		if _, err := h.a.db.PutConnector(t.Context(), "personal", connector.KindGoogle, "me@example.com",
			[]string{gmail.ScopeMetadata}, oauth.Grant{RefreshToken: granted}); err != nil {
			t.Fatal(err)
		}
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		s.reload()
		h.outage(false, store.CauseAccessRevoked)
	})
}

func TestAnExpiredCursorIsOneClosedOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		h.gmail.ExpireHistory()
		h.gmail.Add("t", []string{"INBOX"}, time.Time{}) // moves the mailbox past the expired part
		for range 3 {
			if err := s.tick(); err != nil {
				t.Fatal(err)
			}
			s.reload()
		}
		h.outage(false, store.CauseCursorExpired)
		if out := h.health(); !strings.Contains(out, "new mail late, labels on older mail may be missing, recovered items: 0, missed: unknown") {
			t.Fatalf("health = %s", out)
		}
	})
}

func TestAFailingResyncIsAnExpiredCursor(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		h.gmail.ExpireHistory()
		id := h.gmail.Add("t", []string{"Label_billing"}, time.Time{})
		h.gmail.FailMessage(id, 400)
		if err := s.tick(); err == nil {
			t.Fatal("resync did not fail")
		}
		h.lastSync(11 * time.Minute)
		s.reload()
		if h.outage(true, store.CauseCursorExpired).RecoveredItems != nil {
			t.Fatal("failed scan recorded a count")
		}
		h.gmail.Add("t", []string{"Label_billing"}, time.Time{})
		// Drain any in-flight retry from before the second message arrived.
		if err := s.tick(); err == nil {
			t.Fatal("resync did not fail")
		}
		h.gmail.FailMessage(id, 0)
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if out := h.health("--identity", "personal"); !strings.Contains(out, "recovered items: 2, missed: unknown") {
				t.Fatalf("health = %s", out)
			}
		}
		if out := h.health("--identity", "other"); strings.Contains(out, "recovered items") {
			t.Fatalf("other identity = %s", out)
		}
		h.outage(false, store.CauseCursorExpired)
	})
}

func TestRepeatedReadFailuresAreOneOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		h.gmail.FailNext(10000, 400, nil)
		for range 3 {
			if err := s.tick(); err == nil {
				t.Fatal("read did not fail")
			}
			s.reload()
		}
		if got := h.outages(); len(got) != 0 {
			t.Fatalf("too early: %+v", got)
		}
		h.lastSync(11 * time.Minute)
		s.reload()
		_ = s.tick()
		s.reload()
		if o := h.outage(true, store.CauseReadFailed); !strings.Contains(o.Detail, "HTTP 400") {
			t.Fatalf("outage = %+v", o)
		}
	})
}

func TestABriefFailureIsNoOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		h.lastSync(9 * time.Minute)
		h.gmail.FailNext(1, 400, nil)
		_ = s.tick()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		if got := h.outages(); len(got) != 0 {
			t.Fatalf("outages = %+v", got)
		}
		if out := h.health(); !strings.Contains(out, "  ok  ") {
			t.Fatalf("health = %s", out)
		}
	})
}

func TestDowntimeShowsBeforeAndAfterServeReturns(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		h.lastSync(time.Hour)
		out := h.health()
		if !strings.Contains(out, "no_poll") || !strings.Contains(out, "open") || len(h.outages()) != 0 {
			t.Fatalf("health = %s", out)
		}
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		s.reload()
		h.outage(false, store.CauseNoPoll)
		if out := h.health(); !strings.Contains(out, "no_poll") || !strings.Contains(out, "late") || strings.Contains(out, "open") {
			t.Fatalf("health = %s", out)
		}
	})
}

func TestReportMath(t *testing.T) {
	day := func(d, h int) time.Time { return time.Date(2026, 12, d, h, 0, 0, 0, time.UTC) }
	r := store.SubscriptionRecord{Status: subscription.StatusActive, TrackedSince: day(1, 0)}
	last := &store.Cursor{SyncedAt: day(8, 0)}
	outage := func(from, to time.Time, causes ...string) store.Outage {
		return store.Outage{StartedAt: from, EndedAt: to, Causes: causes}
	}
	for name, c := range map[string]struct {
		r       store.SubscriptionRecord
		cursor  *store.Cursor
		outages []store.Outage
		from    time.Time
		now     time.Time
		state   string
		covered string
		gaps    int
		longest time.Duration
	}{
		"whole week": {r, last, nil, day(1, 0), day(8, 0), "ok", "100.00%", 0, 0},
		"a second short": {r, last, []store.Outage{outage(day(2, 0), day(2, 0).Add(time.Second), "read_failed")},
			day(1, 0), day(8, 0), "ok", "99.99%", 1, time.Second},
		"starts before the period": {r, last, []store.Outage{outage(day(1, 0), day(3, 12), "no_poll")},
			day(3, 0), day(8, 0), "ok", "90.00%", 1, 12 * time.Hour},
		"not recorded yet": {r, &store.Cursor{SyncedAt: day(7, 0)}, nil, day(1, 0), day(8, 0), "failing", "85.71%", 1, 24 * time.Hour},
		"open":             {r, &store.Cursor{SyncedAt: day(7, 0)}, []store.Outage{outage(day(7, 0), time.Time{}, "read_failed")}, day(1, 0), day(8, 0), "failing", "85.71%", 1, 24 * time.Hour},
		"added later": {store.SubscriptionRecord{Status: subscription.StatusActive, TrackedSince: day(4, 12)}, last, nil,
			day(1, 0), day(8, 0), "ok", "50.00%", 1, 84 * time.Hour},
		"first sync failed at first": {store.SubscriptionRecord{Status: subscription.StatusActive, TrackedSince: day(4, 12)}, last,
			[]store.Outage{outage(day(4, 0), day(4, 12), "paused")}, day(1, 0), day(8, 0), "ok", "50.00%", 2, 72 * time.Hour},
		"never synced": {store.SubscriptionRecord{Status: subscription.StatusDisabled}, nil, nil, day(1, 0), day(8, 0), "disabled", "0.00%", 1, 168 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			got := report(c.r, c.cursor, c.outages, c.from, day(8, 0), c.now, 10*time.Minute)
			if got.state != c.state || got.covered() != c.covered || len(got.gaps) != c.gaps || got.longest() != c.longest {
				t.Fatalf("report = %+v, covered %s, longest %v", got, got.covered(), got.longest())
			}
		})
	}
}

func TestHealthFlags(t *testing.T) {
	h := newHarness(t, t.TempDir()+"/gna.db")
	h.lastSync(time.Minute)
	if out := h.health("--identity", "company"); strings.Contains(out, "billing") {
		t.Fatalf("another identity's subscription: %s", out)
	}
	if out := h.health("--from", "2026-12-01", "--to", "2026-12-02T08:00:00+08:00"); !strings.Contains(out, "2026-12-01T00:00:00Z to 2026-12-02T00:00:00Z") {
		t.Fatalf("health = %s", out)
	}
	for _, bad := range [][]string{{"--from", "yesterday"}, {"--from", "2026-12-02", "--to", "2026-12-01"}, {"extra"}} {
		h.run(true, func(out *bytes.Buffer) error { return h.a.health(t.Context(), bad, out) })
	}
}

// A label given to older mail while the history was lost is not recovered, so MAIL must not say so.
func TestAResyncMissesALabelOnOlderMail(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		h := newHarness(t, dsn)
		older := h.gmail.Add("older", []string{"INBOX"}, time.Now().Add(-48*time.Hour))
		s := h.serve()
		s.reload()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		arrived := h.gmail.Add("arrived", []string{"Label_billing"}, time.Time{})
		h.gmail.AddLabel(older, "Label_billing")
		h.gmail.ExpireHistory()
		if err := s.tick(); err != nil {
			t.Fatal(err)
		}
		events, err := h.a.db.Events(t.Context(), h.sub.ID)
		if err != nil || len(events) != 1 || events[0].ItemIDs[0] != arrived {
			t.Fatalf("events = %+v, %v", events, err)
		}
		if o := h.outages(); len(o) != 1 || o[0].Recovered != store.RecoveredNewMail {
			t.Fatalf("outages = %+v", o)
		}
	})
}

func TestMailState(t *testing.T) {
	for recovered, want := range map[string]string{
		store.RecoveredAll: "late", store.RecoveredNone: "may be missing", "": "not known yet",
		store.RecoveredNewMail: "new mail late, labels on older mail may be missing",
	} {
		if got := mailState(store.Outage{Recovered: recovered}); got != want {
			t.Errorf("%q = %q", recovered, got)
		}
	}
}

func TestAMessageRefusedForAuthorizationIsRevokedAccess(t *testing.T) {
	for _, err := range []error{&gmail.HTTPError{Status: 401}, connector.ErrRevoked} {
		if got := outageCause(err); got != store.CauseAccessRevoked {
			t.Errorf("%v = %q", err, got)
		}
	}
	if got := outageCause(&gmail.HTTPError{Status: 500}); got != "" {
		t.Errorf("HTTP 500 = %q", got)
	}
}

func TestTheOutageThresholdFollowsALongPollInterval(t *testing.T) {
	t.Setenv("GNA_SECRET_KEY", "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=")
	for interval, want := range map[string]time.Duration{"": 10 * time.Minute, "1m": 10 * time.Minute, "30m": time.Hour} {
		t.Setenv("GNA_DATABASE_URL", t.TempDir()+"/gna.db")
		t.Setenv("GNA_POLL_INTERVAL", interval)
		a, err := open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if a.db.OutageAfter != want {
			t.Errorf("poll %q: threshold %v, want %v", interval, a.db.OutageAfter, want)
		}
		_ = a.db.Close()
	}
}

// Losses the clock could not measure, or dated by a clock that has gone back since, still
// show, and a sync dated in the future is not taken for a recent one.
func TestReportWithAClockThatWentBack(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	from := now.Add(-7 * 24 * time.Hour)
	r := store.SubscriptionRecord{Status: subscription.StatusActive, TrackedSince: from.Add(-time.Hour)}
	lost := func(start, end time.Time) []store.Outage {
		return []store.Outage{{StartedAt: start, EndedAt: end, Causes: []string{store.CauseCursorExpired}, Recovered: store.RecoveredNone}}
	}
	for name, c := range map[string]struct {
		synced  time.Time
		outages []store.Outage
		to      time.Time
		state   string
		gaps    int
	}{
		"no length":             {now, lost(now.Add(-time.Hour), now.Add(-time.Hour)), now, "ok", 1},
		"no length at the end":  {now, lost(now, now), now, "ok", 1},
		"in the future":         {now, lost(now.Add(time.Hour), now.Add(2*time.Hour)), now, "ok", 1},
		"after an older period": {now, lost(now.Add(-time.Hour), now.Add(-time.Hour)), now.Add(-2 * time.Hour), "ok", 0},
		"ended as it began":     {now, lost(from.Add(-time.Hour), from), now, "ok", 0},
		"synced in the future":  {now.Add(time.Hour), nil, now, "failing", 1},
		"a small step":          {now.Add(30 * time.Second), nil, now, "ok", 0},
	} {
		t.Run(name, func(t *testing.T) {
			got := report(r, &store.Cursor{SyncedAt: c.synced}, c.outages, from, c.to, now, 10*time.Minute)
			if got.state != c.state || len(got.gaps) != c.gaps || (got.covered() == "100.00%") != (c.gaps == 0) {
				t.Fatalf("report = %+v, covered %s", got, got.covered())
			}
		})
	}
}
