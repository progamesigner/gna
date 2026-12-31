package detector_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/huginn"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

type received struct {
	path, key, auth string
	body            huginn.Payload
}

// fakeHuginn records every request and answers with status.
type fakeHuginn struct {
	*httptest.Server
	mu     sync.Mutex
	status int
	got    []received
}

func newFakeHuginn(t *testing.T) *fakeHuginn {
	f := &fakeHuginn{status: http.StatusAccepted}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/" && r.Header.Get("Authorization") == "" {
			return // not from Gná: some hosts probe every new local port
		}
		var p huginn.Payload
		_ = json.NewDecoder(r.Body).Decode(&p)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.got = append(f.got, received{r.Method + " " + r.URL.Path, r.Header.Get("Idempotency-Key"), r.Header.Get("Authorization"), p})
		w.WriteHeader(f.status)
	}))
	t.Cleanup(f.Close)
	return f
}

// useHuginn stores a sink for the subscription's identity and trigger the way
// `gna sink set huginn` does.
func (e *env) useHuginn(h *fakeHuginn) { e.sinkFor(h, e.sub.Identity, e.sub.Trigger) }

func (e *env) sinkFor(h *fakeHuginn, identity, trigger string) {
	if err := e.db.PutSink(e.ctx, identity, trigger, huginn.Kind, h.URL, "trigger-token"); err != nil {
		e.t.Fatal(err)
	}
	e.d.Sink = huginn.FromStore(e.db, nil)
}

func (f *fakeHuginn) set(status int) { f.mu.Lock(); f.status = status; f.mu.Unlock() }
func (f *fakeHuginn) requests() []received {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.got)
}

func TestShadowModeRecordsAndSendsNothing(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.tick(baseline)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))

	got := e.events()
	if len(got) != 1 || got[0].Status != store.StatusShadow || got[0].Account != "me@example.com" ||
		got[0].ObjectID != "thread-a" || got[0].Position == "" || len(got[0].ItemIDs) != 1 {
		t.Fatalf("events = %+v", got)
	}
	if r := h.requests(); len(r) != 0 {
		t.Fatalf("Huginn got %+v", r)
	}
}

func TestHuginnSinkDeliversOnceWithIdempotencyKey(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.useHuginn(h)
	e.tick(baseline)
	id := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	e.tick(events(0))

	r := h.requests()
	if len(r) != 1 {
		t.Fatalf("requests = %+v", r)
	}
	if r[0].path != "POST /v1/triggers/gmail-billing" || r[0].auth != "Bearer trigger-token" ||
		r[0].key != fmt.Sprintf("gna:personal:gmail:billing:%d:thread-a:%s", e.sub.ID, id) {
		t.Fatalf("request = %+v", r[0])
	}
	c := r[0].body.Context
	if r[0].body.Correlation["object_id"] != "thread-a" || c.Identity != "personal" || r[0].body.Correlation["identity"] != "personal" || c.Source != "gmail" || c.Account != "me@example.com" ||
		!slices.Equal(c.ItemIDs, []string{id}) || c.Version == "" || r[0].body.Prompt == "" {
		t.Fatalf("body = %+v", r[0].body)
	}
	if got := e.events(); got[0].Status != store.StatusDelivered || got[0].Attempts != 1 {
		t.Fatalf("event = %+v", got[0])
	}
}

func TestFailedDeliveryRetriesWithTheSameKey(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	h.set(http.StatusServiceUnavailable)
	e.useHuginn(h)
	e.tick(baseline)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	if got := e.events(); got[0].Status != store.StatusPending || got[0].Attempts != 1 || got[0].LastError == "" {
		t.Fatalf("event = %+v", got[0])
	}

	h.set(http.StatusAccepted)
	e.d.DeliveryClock = func() time.Time { return time.Now().Add(time.Hour) }
	e.tick(events(0))
	r := h.requests()
	if len(r) != 2 || r[0].key != r[1].key {
		t.Fatalf("requests = %+v", r)
	}
	if got := e.events(); got[0].Status != store.StatusDelivered || got[0].Attempts != 2 {
		t.Fatalf("event = %+v", got[0])
	}
}

// Huginn answers 202. A page in front of it, such as an access proxy's login, does not count.
func TestOnlyHuginnsAnswerCountsAsDelivered(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	login := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/login" {
			http.Redirect(w, r, "/login", http.StatusFound)
		}
	}))
	t.Cleanup(login.Close)
	if err := e.db.PutSink(e.ctx, e.sub.Identity, e.sub.Trigger, huginn.Kind, login.URL, "trigger-token"); err != nil {
		t.Fatal(err)
	}
	e.d.Sink = huginn.FromStore(e.db, nil)
	e.tick(baseline)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	if got := e.events()[0]; got.Status != store.StatusPending || got.LastError != "huginn: HTTP 302" {
		t.Fatalf("after a redirect: %+v", got)
	}

	e.useHuginn(h)
	h.set(http.StatusOK)
	e.d.DeliveryClock = func() time.Time { return time.Now().Add(time.Hour) }
	e.tick(events(0))
	if got := e.events()[0]; got.Status != store.StatusPending || got.LastError != "huginn: HTTP 200" {
		t.Fatalf("after a 200: %+v", got)
	}
}

// A Huginn that never answers costs a tick one timeout, after the source was read.
func TestHungSinkDoesNotDelayDetection(t *testing.T) {
	e := newEnv(t)
	var sends atomic.Int64
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			return // not from Gná: some hosts probe every new local port
		}
		sends.Add(1)
		_, _ = io.Copy(io.Discard, r.Body) // so the server notices the client leaving
		<-r.Context().Done()
	}))
	t.Cleanup(hung.Close)
	if err := e.db.PutSink(e.ctx, e.sub.Identity, e.sub.Trigger, huginn.Kind, hung.URL, "trigger-token"); err != nil {
		t.Fatal(err)
	}
	e.d.Sink = huginn.FromStore(e.db, &http.Client{Timeout: 100 * time.Millisecond})
	if _, err := e.db.Record(e.ctx, e.sub, []store.Change{{Item: "1", Object: "1"}, {Item: "2", Object: "2"}, {Item: "3", Object: "3"}},
		"1000", time.Now(), store.StatusPending); err != nil {
		t.Fatal(err)
	}
	gm := *e.d.Sources["gmail"].(*gmail.Source)
	client, before := gm.Client, int64(0)
	gm.Client = func(account string) *gmail.Client { before = sends.Load(); return client(account) }
	e.d.Sources = map[string]source.Source{"gmail": &gm}
	e.tick(events(0))
	if n := sends.Load(); before != 0 || n != 1 {
		t.Fatalf("%d sends timed out before Gmail was read, %d in all; want 0 and 1", before, n)
	}

	// Nothing is given up: every event arrives once Huginn answers.
	h := newFakeHuginn(t)
	e.useHuginn(h)
	e.d.DeliveryClock = func() time.Time { return time.Now().Add(time.Hour) }
	e.tick(events(0))
	if r := h.requests(); len(r) != 3 {
		t.Fatalf("requests = %+v", r)
	}
}

// Archiving cancels what was not sent yet. The send in flight may finish, but is not retried,
// and a later subscription with the same slug still sends its own events.
func TestArchiveCancelsUnsentEvents(t *testing.T) {
	for answer, want := range map[int]string{http.StatusAccepted: store.StatusDelivered, http.StatusServiceUnavailable: store.StatusShadow} {
		t.Run(want, func(t *testing.T) {
			e := newEnv(t)
			var keys []string
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					return
				}
				keys = append(keys, r.Header.Get("Idempotency-Key"))
				if len(keys) > 1 {
					w.WriteHeader(http.StatusAccepted)
					return
				}
				e.setStatus(subscription.StatusArchived)
				w.WriteHeader(answer)
			}))
			t.Cleanup(h.Close)
			if err := e.db.PutSink(e.ctx, e.sub.Identity, e.sub.Trigger, huginn.Kind, h.URL, "trigger-token"); err != nil {
				t.Fatal(err)
			}
			e.d.Sink = huginn.FromStore(e.db, nil)
			record := func(items ...string) []store.Event {
				var changes []store.Change
				for _, i := range items {
					changes = append(changes, store.Change{Item: i, Object: i})
				}
				recorded, err := e.db.Record(e.ctx, e.sub, changes, "1000", time.Now(), store.StatusPending)
				if err != nil {
					t.Fatal(err)
				}
				return recorded
			}
			sent := []string{record("1", "2")[0].IdempotencyKey}
			for range 2 { // the worker keeps ticking until the next reload
				_, _ = e.d.Tick(e.ctx, e.sub)
			}
			if !slices.Equal(keys, sent) {
				t.Fatalf("sent %v, want %v", keys, sent)
			}
			got := e.events()
			if got[0].Status != want || got[1].Status != store.StatusShadow || got[1].Attempts != 0 ||
				!strings.Contains(got[1].LastError, "archived") {
				t.Fatalf("events = %+v", got)
			}

			e.sub = storetest.Subscription(t, e.db, "personal", "billing", "me@example.com", label, "gmail-billing")
			sent = append(sent, record("1")[0].IdempotencyKey)
			e.tick(events(0))
			if got := e.events(); !slices.Equal(keys, sent) || got[0].Status != store.StatusDelivered {
				t.Fatalf("sent %v, want %v; events = %+v", keys, sent, got)
			}
		})
	}
}

// A sink serves exactly one identity and trigger; any other pair stays in Shadow mode.
func TestSinksMatchIdentityAndTriggerExactly(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.sinkFor(h, "company", e.sub.Trigger)
	e.sinkFor(h, e.sub.Identity, "gmail-other")
	e.tick(baseline)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	if got := e.events(); len(got) != 1 || got[0].Status != store.StatusShadow {
		t.Fatalf("events = %+v", got)
	}
	if r := h.requests(); len(r) != 0 {
		t.Fatalf("Huginn got %+v", r)
	}
}

// A pending event goes to the sink of the trigger it was recorded under, even after
// the subscription moved to another trigger.
func TestPendingEventsKeepTheirTrigger(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	h.set(http.StatusServiceUnavailable)
	e.useHuginn(h)
	e.tick(baseline)
	e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))

	r, err := e.db.SubscriptionBySlug(e.ctx, e.sub.Identity, e.sub.Slug)
	if err != nil {
		t.Fatal(err)
	}
	r.RouteConfig, _ = subscription.EncodeRoute("gmail-moved")
	if r, err = e.db.UpdateSubscription(e.ctx, r); err != nil {
		t.Fatal(err)
	}
	if e.sub, err = r.Subscription("label"); err != nil {
		t.Fatal(err)
	}
	h.set(http.StatusAccepted)
	e.d.DeliveryClock = func() time.Time { return time.Now().Add(time.Hour) }
	e.tick(events(0))
	got := h.requests()
	if last := got[len(got)-1]; last.path != "POST /v1/triggers/gmail-billing" {
		t.Fatalf("requests = %+v", got)
	}
	if ev := e.events(); ev[0].Status != store.StatusDelivered {
		t.Fatalf("events = %+v", ev)
	}
}

func TestEnablingSinkNeverSendsShadowItemsOnReplay(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.tick(baseline)
	start, err := e.db.Cursor(e.ctx, e.sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	old := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	if err := e.db.Close(); err != nil {
		t.Fatal(err)
	}
	e.open()
	e.useHuginn(h)
	e.tick(events(0))
	if n := len(h.requests()); n != 0 {
		t.Fatalf("enabling the sink sent %d requests", n)
	}

	// Replay the Shadow message in the same poll as a fresh reply.
	if _, err := e.db.Record(e.ctx, e.sub, nil, start.Position, time.Now(), store.StatusShadow); err != nil {
		t.Fatal(err)
	}
	reply := e.gmail.Add("thread-a", []string{label}, time.Time{})
	e.tick(events(1))
	e.gmail.AddLabel(old, label)
	e.tick(events(0))

	r := h.requests()
	if len(r) != 1 {
		t.Fatalf("got %d requests, want one", len(r))
	}
	if ids := r[0].body.Context.ItemIDs; !slices.Equal(ids, []string{reply}) {
		t.Fatalf("sent %v, want only %s", ids, reply)
	}
	got := e.events()
	if len(got) != 2 || got[0].Status != store.StatusShadow || got[0].Attempts != 0 ||
		!slices.Equal(got[0].ItemIDs, []string{old}) || got[1].Status != store.StatusDelivered {
		t.Fatalf("unexpected event history for %s and %s", old, reply)
	}
}

func TestDeliveryBackoffSurvivesRestart(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(e.t)
	h.set(404)
	e.useHuginn(h)
	e.tick(baseline)
	e.pend("a")
	e.tick(events(0))
	e.db.Close()
	e.open()
	e.useHuginn(h)
	e.tick(events(0))
	if len(h.requests()) != 1 {
		e.t.Fatal("retried immediately after restart")
	}
}

func TestDeliveryFailureBudget(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.useHuginn(h)
	now := time.Now().UTC().Truncate(time.Second)
	e.d.DeliveryClock = func() time.Time { return now }
	e.tick(baseline)
	e.pend("a")
	for i, status := range []int{408, 429, 500, 503, 502, 504, 401, 403, 404, 500, 400, 409, 422} {
		h.set(status)
		e.tick(events(0))
		got := e.events()[0]
		if got.Attempts != i+1 {
			t.Fatalf("attempt %d: %+v", i+1, got)
		}
		if status == 422 {
			break
		}
		due := now.Add(min(time.Minute<<i, time.Hour))
		if got.Status != "pending" || !got.NextAttemptAt.Equal(due) {
			t.Fatalf("want pending until %v, got %+v", due, got)
		}
		now = due.Add(-time.Millisecond)
		e.tick(events(0))
		if len(h.requests()) != i+1 {
			t.Fatal("early retry")
		}
		now = due
	}
	h.set(202)
	now = now.Add(time.Hour)
	e.tick(events(0))
	ev := e.events()[0]
	ns, err := e.db.Notices(e.ctx)
	if err != nil || len(ns) != 2 || ns[1].Kind != "delivery_failed" || ns[1].Identity != e.sub.Identity || ev.Status != "failed" || !ev.NextAttemptAt.IsZero() {
		t.Fatalf("event %+v notices %+v err %v", ev, ns, err)
	}
	if err := e.db.RetryEvent(e.ctx, e.sub.Identity, ev.ID); err != nil {
		t.Fatal(err)
	}
	e.tick(events(0))
	if got := e.events()[0]; got.Status != "delivered" || got.PermanentFailures != 0 || got.Attempts != 14 || h.requests()[13].key != h.requests()[0].key {
		t.Fatalf("retry: %+v", got)
	}
}

// While Huginn accepts nothing, a subscription leaves one notice, not one per event.
func TestEachHuginnOutageLeavesOneNotice(t *testing.T) {
	e := newEnv(t)
	h := newFakeHuginn(t)
	e.useHuginn(h)
	e.tick(baseline)
	now := time.Now().Add(-12 * time.Hour)
	e.d.DeliveryClock = func() time.Time { return now }
	for outage, status := range []int{404, 500} {
		h.set(status)
		e.pend(strconv.Itoa(outage)+"a", strconv.Itoa(outage)+"b", strconv.Itoa(outage)+"c")
		for minute := 0; minute <= 240; minute += 5 {
			e.tick(events(0))
			want := outage
			if minute > 85 {
				want++
			}
			if ns, err := e.db.Notices(e.ctx); err != nil || minute <= 60 && len(ns) != outage || minute > 85 && len(ns) != want {
				t.Fatalf("outage %d, minute %d: notices = %+v, %v", outage, minute, ns, err)
			}
			now = now.Add(5 * time.Minute)
		}
		h.set(http.StatusAccepted)
		now = now.Add(time.Hour)
		e.tick(events(0))
		for _, ev := range e.events() {
			if ev.Status != store.StatusDelivered {
				t.Fatalf("after recovery: %+v", ev)
			}
		}
		// Deliveries are dated by the real clock; the next outage has to come after them.
		now = time.Now().Add(time.Hour)
	}
}
