package detector_test

// The roadmap's phase-1 acceptance criteria for Gná detection.

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

const label = "Label_billing"

var quiet = storetest.Quiet

type env struct {
	t     *testing.T
	ctx   context.Context
	gmail *fakegmail.Server
	db    *store.Store
	dsn   string
	d     *detector.Detector
	sub   subscription.Subscription
}

func newEnv(t *testing.T) *env {
	e := &env{
		t:     t,
		ctx:   t.Context(),
		gmail: fakegmail.New(t),
		dsn:   storetest.DSN(t),
	}
	e.open()
	e.sub = storetest.Subscription(t, e.db, "personal", "billing", "me@example.com", label, "gmail-billing")
	return e
}

// open (re)opens the database and builds a fresh detector, as a restarted process would.
func (e *env) open() {
	e.db = storetest.Open(e.t, e.dsn)
	gm := &gmail.Source{
		Client:         func(string) *gmail.Client { return e.gmail.Client() },
		Store:          e.db,
		ResyncSkew:     24 * time.Hour,
		MaxResyncPages: 10,
	}
	e.d = &detector.Detector{Sources: map[string]source.Source{"gmail": gm}, Store: e.db, Log: quiet}
}

func (e *env) tick(want detector.Outcome) {
	e.t.Helper()
	got, err := e.d.Tick(e.ctx, e.sub)
	if err != nil {
		e.t.Fatalf("tick: %v", err)
	}
	if got != want {
		e.t.Fatalf("tick = %+v, want %+v", got, want)
	}
}

func (e *env) events() []store.Event {
	e.t.Helper()
	events, err := e.db.Events(e.ctx, e.sub.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	return events
}

func (e *env) messageIDs() []string {
	var ids []string
	for _, ev := range e.events() {
		ids = append(ids, ev.ItemIDs...)
	}
	return ids
}

func (e *env) worker(poll time.Duration) *watch.Worker {
	w := watch.StartWorker(e.sub, e.d.Tick, poll, watch.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}, quiet)
	e.t.Cleanup(w.Stop)
	return w
}

func (e *env) hasCursor() bool { c, _ := e.db.Cursor(e.ctx, e.sub.ID); return c != nil }

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

var baseline = detector.Outcome{Baseline: true}

func events(n int) detector.Outcome { return detector.Outcome{Events: n} }

func TestBaselineReportsNoExistingMail(t *testing.T) {
	e := newEnv(t)
	e.gmail.Add("t-old", []string{label}, time.Time{})
	e.tick(baseline)
	e.tick(events(0))
	if got := e.events(); len(got) != 0 {
		t.Fatalf("events = %v", got)
	}
}

// slowSource lets something happen after the detector read its cursor.
type slowSource struct {
	source.Source
	meanwhile func()
}

func (s slowSource) Observe(ctx context.Context, sub subscription.Subscription, c *store.Cursor) (source.Result, error) {
	s.meanwhile()
	return s.Source.Observe(ctx, sub, c)
}

func TestMailBetweenTwoBaselinesIsReported(t *testing.T) {
	e := newEnv(t)
	var id string
	other := *e.d
	other.Sources = map[string]source.Source{"gmail": slowSource{e.d.Sources["gmail"], func() {
		e.tick(baseline)
		id = e.gmail.Add("t-1", []string{label}, time.Time{})
	}}}
	_, err := other.Tick(e.ctx, e.sub)
	e.d.Tick(e.ctx, e.sub)
	if got := e.messageIDs(); !errors.Is(err, store.ErrConflict) || !slices.Equal(got, []string{id}) {
		t.Fatalf("second baseline = %v, then reported %v, want %s", err, got, id)
	}
}

func TestOnlyTheSubscribedLabelIsReported(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	e.gmail.Add("t-1", []string{"INBOX"}, time.Time{})
	labelled := e.gmail.Add("t-2", []string{"INBOX", label}, time.Time{})
	e.tick(events(1))
	if got := e.messageIDs(); !slices.Equal(got, []string{labelled}) {
		t.Fatalf("reported %v", got)
	}
}

func TestLabelAddedLaterReportsOnce(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	id := e.gmail.Add("t-1", []string{"INBOX"}, time.Time{})
	e.tick(events(0))
	e.gmail.AddLabel(id, label)
	e.tick(events(1))
	e.tick(events(0))
}

func TestRepliesInOneTickBecomeOneEventPerThread(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	a := e.gmail.Add("thread-a", []string{label}, time.Time{})
	b := e.gmail.Add("thread-a", []string{label}, time.Time{})
	c := e.gmail.Add("thread-a", []string{label}, time.Time{})
	other := e.gmail.Add("thread-b", []string{label}, time.Time{})
	e.tick(events(2))

	got := e.events()
	if got[0].ObjectID != "thread-a" || !slices.Equal(got[0].ItemIDs, []string{a, b, c}) ||
		got[1].ObjectID != "thread-b" || !slices.Equal(got[1].ItemIDs, []string{other}) {
		t.Fatalf("events = %+v", got)
	}
}

func TestDuplicatePushHintsDoNotNotifyTwice(t *testing.T) {
	e := newEnv(t)
	w := e.worker(time.Hour)
	eventually(t, "baseline", e.hasCursor)

	e.gmail.Add("thread-a", []string{label}, time.Time{})
	for range 5 {
		w.Hint()
	}
	if _, err := w.TickNow(e.ctx); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		w.Hint()
	}
	if _, err := w.TickNow(e.ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.events(); len(got) != 1 || got[0].ObjectID != "thread-a" {
		t.Fatalf("events = %+v", got)
	}
}

func TestLaterReplyWakesTheThreadWithoutRepeats(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	first := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	reply := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))

	got := e.events()
	if !slices.Equal(got[0].ItemIDs, []string{first}) || !slices.Equal(got[1].ItemIDs, []string{reply}) {
		t.Fatalf("events = %+v", got)
	}
	if got[0].ObjectID != got[1].ObjectID || got[0].IdempotencyKey == got[1].IdempotencyKey {
		t.Fatalf("want same thread, different keys: %+v", got)
	}
}

func TestMissedPushIsCaughtByPeriodicPoll(t *testing.T) {
	e := newEnv(t)
	e.worker(50 * time.Millisecond)
	eventually(t, "baseline", e.hasCursor)

	// No hint is ever sent for this message.
	id := e.gmail.Add("thread-a", []string{label}, time.Time{})
	eventually(t, "catch-up poll", func() bool { return slices.Equal(e.messageIDs(), []string{id}) })
}

func TestRestartDoesNotReportOldMail(t *testing.T) {
	e := newEnv(t)
	w := e.worker(time.Hour)
	eventually(t, "baseline", e.hasCursor)
	id := e.gmail.Add("thread-a", []string{label}, time.Time{})
	if _, err := w.TickNow(e.ctx); err != nil {
		t.Fatal(err)
	}

	// Reopen the database with a fresh detector.
	w.Stop()
	if err := e.db.Close(); err != nil {
		t.Fatal(err)
	}
	e.open()
	out, err := e.worker(time.Hour).TickNow(e.ctx)
	if err != nil || out != events(0) {
		t.Fatalf("tick after restart = %+v, %v", out, err)
	}
	if got := e.messageIDs(); !slices.Equal(got, []string{id}) {
		t.Fatalf("reported %v", got)
	}
}

func TestReplayedHistoryRangeReportsNothing(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	c, _ := e.db.Cursor(e.ctx, e.sub.ID)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.gmail.Add("thread-b", []string{label}, time.Time{})
	e.tick(events(2))

	// A crash before the cursor advanced: the same range is read again.
	if _, err := e.db.Record(e.ctx, e.sub, nil, c.Position, time.Now(), store.StatusShadow); err != nil {
		t.Fatal(err)
	}
	e.tick(events(0))
	if got := e.events(); len(got) != 2 {
		t.Fatalf("events = %+v", got)
	}
}

// setStatus changes the subscription the way `gna subscription disable` does from another process.
func (e *env) setStatus(status string) {
	e.t.Helper()
	r, err := e.db.SubscriptionBySlug(e.ctx, e.sub.Identity, e.sub.Slug)
	if err != nil {
		e.t.Fatal(err)
	}
	r.Status = status
	if _, err := e.db.UpdateSubscription(e.ctx, r); err != nil {
		e.t.Fatal(err)
	}
}

// Archiving frees the slug: mail the archived subscription reported must not block its successor.
func TestReusedSlugKeepsDetecting(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	old := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))

	e.setStatus(subscription.StatusArchived)
	e.sub = storetest.Subscription(t, e.db, "personal", "billing", "me@example.com", label, "gmail-billing")
	e.tick(baseline)
	// The old message gets the label again, e.g. unsnoozed or moved back to the inbox.
	e.gmail.AddLabel(old, label)
	fresh := e.gmail.Add("thread-b", []string{label}, time.Time{})
	e.tick(events(2))
	if got := e.messageIDs(); !slices.Equal(got, []string{old, fresh}) {
		t.Fatalf("reported %v", got)
	}
	e.tick(events(0))
}

// A poll can fire between `disable` and the next reload. It must not leave a cursor that
// `enable` would continue from.
func TestEnableTakesAFreshBaseline(t *testing.T) {
	e := newEnv(t)
	m := &watch.Manager{FilterKeys: map[string]string{"gmail": "label"}, Store: e.db, Tick: e.d.Tick, Poll: time.Hour,
		Backoff: watch.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond}, Log: quiet}
	defer m.StopAll()
	m.Reload(e.ctx)
	eventually(t, "baseline", e.hasCursor)

	e.setStatus(subscription.StatusDisabled)
	_, _ = m.Worker("personal", "billing").TickNow(e.ctx)
	m.Reload(e.ctx)
	e.gmail.Add("while-disabled", []string{label}, time.Time{})

	e.setStatus(subscription.StatusActive)
	m.Reload(e.ctx)
	if _, err := m.Worker("personal", "billing").TickNow(e.ctx); err != nil {
		t.Fatal(err)
	}
	if got := e.events(); len(got) != 0 {
		t.Fatalf("mail from the disabled period was reported: %+v", got)
	}
}

// Another replica may still run the old spec; it must not undo the new baseline.
func TestStaleWorkerCannotMoveTheCursor(t *testing.T) {
	e := newEnv(t)
	stale := e.sub
	e.tick(baseline)
	r, _ := e.db.SubscriptionBySlug(e.ctx, "personal", "billing")
	r.Spec, _ = subscription.EncodeSpec("label", "Label_new")
	r, err := e.db.UpdateSubscription(e.ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	e.sub, _ = r.Subscription("label")
	e.tick(baseline)
	id := e.gmail.Add("thread-a", []string{"Label_new"}, time.Time{})
	_, _ = e.d.Tick(e.ctx, stale)
	e.tick(events(1))
	if got := e.messageIDs(); !slices.Equal(got, []string{id}) {
		t.Fatalf("reported %v", got)
	}
}

func TestAllHistoryPagesAreFollowed(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	var ids []string
	for range 5 {
		ids = append(ids, e.gmail.Add("", []string{label}, time.Time{}))
	}
	e.tick(events(5))
	if got := e.messageIDs(); !slices.Equal(got, ids) {
		t.Fatalf("reported %v, want %v", got, ids)
	}
}

// Only a resync that moved the cursor leaves its notice: not a failed one, nor a dry run.
func TestExpiredCursorLeavesOneNotice(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	e.gmail.ExpireHistory()
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	if p, err := e.d.DryRun(e.ctx, e.sub); err != nil || len(p.Events) != 1 {
		t.Fatalf("dry run = %+v, %v", p, err)
	}
	working := e.d.Sources
	gm := *working["gmail"].(*gmail.Source)
	gm.Client = func(string) *gmail.Client {
		c := e.gmail.Client()
		c.Retries, c.HTTP = 0, &http.Client{Transport: noMessages{}}
		return c
	}
	e.d.Sources = map[string]source.Source{"gmail": &gm}
	for range 2 {
		if _, err := e.d.Tick(e.ctx, e.sub); err == nil {
			t.Fatal("want a failed resync")
		}
	}
	if n, _ := e.db.Notices(e.ctx); len(n) != 0 {
		t.Fatalf("notices before the resync = %+v", n)
	}
	e.d.Sources = working
	e.tick(events(1))
	if n, _ := e.db.Notices(e.ctx); len(n) != 1 || n[0].Kind != store.NoticeCursorExpired {
		t.Fatalf("notices = %+v", n)
	}
}

// noMessages is a Gmail that cannot list messages.
type noMessages struct{}

func (noMessages) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/messages") {
		return nil, errors.New("connection reset")
	}
	return http.DefaultTransport.RoundTrip(r)
}

// A resync reads a limited number of pages. When mail may lie beyond them, a notice says so.
func TestResyncBeyondTheLimitLeavesANotice(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	e.gmail.ExpireHistory()
	for range 25 { // the fake lists 2 per page, so 10 pages hold 20
		e.gmail.Add("", []string{label}, time.Time{})
	}
	e.tick(events(20))
	gaps, err := e.db.Outages(e.ctx, e.sub.ID, time.Time{}, time.Now().Add(time.Minute))
	if err != nil || len(gaps) != 1 || gaps[0].Recovered != store.RecoveredNone || gaps[0].RecoveredItems == nil || *gaps[0].RecoveredItems != 20 {
		t.Fatalf("truncated scan = %+v, %v", gaps, err)
	}
	notices, _ := e.db.Notices(e.ctx)
	if !slices.ContainsFunc(notices, func(n store.Notice) bool { return strings.Contains(n.Detail, "older mail may be missing") }) {
		t.Fatalf("5 messages were dropped; notices = %+v", notices)
	}
}

func TestExpiredCursorResyncsOnce(t *testing.T) {
	e := newEnv(t)
	now := time.Now()
	e.gmail.Add("t-ancient", []string{label}, now.Add(-30*24*time.Hour))
	e.tick(baseline)
	seen := e.gmail.Add("t-seen", []string{label}, time.Time{})
	e.tick(events(1))

	// Gmail drops our history window while mail keeps arriving.
	e.gmail.ExpireHistory()
	gap := []string{
		e.gmail.Add("t-delayed", []string{label}, now.Add(-4*time.Hour)),
		e.gmail.Add("t-gap-2", []string{label}, time.Time{}),
		e.gmail.Add("t-gap-3", []string{label}, time.Time{}),
	}
	e.tick(events(3))
	if got := e.messageIDs(); !slices.Equal(got, append([]string{seen}, gap...)) {
		t.Fatalf("reported %v", got)
	}
	notices, _ := e.db.Notices(e.ctx)
	if len(notices) != 1 || notices[0].Kind != "cursor_expired" || notices[0].Subject != "billing" {
		t.Fatalf("notices = %+v", notices)
	}

	// The new cursor works and nothing repeats.
	later := e.gmail.Add("t-later", []string{label}, time.Time{})
	e.tick(events(1))
	if got := e.messageIDs(); got[len(got)-1] != later || len(got) != 5 {
		t.Fatalf("reported %v", got)
	}
}

func TestResyncCountsNewItemsOnce(t *testing.T) {
	e := newEnv(t)
	e.tick(baseline)
	before, err := e.db.Cursor(e.ctx, e.sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.gmail.ExpireHistory()
	a := e.gmail.Add("same", []string{label}, time.Time{})
	b := e.gmail.Add("same", []string{label}, time.Time{})
	e.gmail.RepeatFirstPage()
	position, err := e.gmail.Client().Profile(e.ctx)
	if err != nil || position == before.Position {
		t.Fatalf("profile = %s, %v", position, err)
	}
	check := func(position string, counts ...int) {
		t.Helper()
		h, err := e.db.Health(e.ctx, e.sub.Identity, time.Time{}, time.Now())
		if err != nil || len(h) != 1 || h[0].Cursor == nil || h[0].Cursor.Position != position || len(h[0].Outages) != len(counts) {
			t.Fatalf("health = %+v, %v", h, err)
		}
		for i, want := range counts {
			o := h[0].Outages[i]
			if o.RecoveredItems == nil || *o.RecoveredItems != want {
				t.Fatalf("outage %d = %+v, want %d new items", i, o, want)
			}
		}
	}
	if p, err := e.d.DryRun(e.ctx, e.sub); err != nil || len(p.Events) != 1 {
		t.Fatalf("preview = %+v, %v", p, err)
	}
	check(before.Position)
	stale := e.sub
	stale.Version++
	if _, err := e.d.Tick(e.ctx, stale); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale tick = %v", err)
	}
	check(before.Position)
	if len(e.events()) != 0 {
		t.Fatal("uncommitted events")
	}
	e.tick(events(1))
	check(position, 2)
	if err := e.db.Close(); err != nil {
		t.Fatal(err)
	}
	e.open()
	sink := newFakeHuginn(t)
	e.useHuginn(sink)
	e.tick(events(0))
	check(position, 2)
	if _, err := e.db.Record(e.ctx, e.sub, nil, before.Position, time.Now(), store.StatusShadow); err != nil {
		t.Fatal(err)
	}
	e.tick(events(0))
	check(position, 2, 0)
	if len(sink.requests()) != 0 {
		t.Fatal("replay sent Shadow mail")
	}
	if got := e.events(); len(got) != 1 || got[0].Status != store.StatusShadow || !slices.Equal(got[0].ItemIDs, []string{a, b}) {
		t.Fatalf("events = %+v", got)
	}
}
