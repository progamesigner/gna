package detector_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/huginn"
	"github.com/progamesigner/gna/internal/store"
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

// useHuginn stores the sink the way `gna sink set huginn` does.
func (e *env) useHuginn(h *fakeHuginn) {
	if err := e.db.SetCredential(e.ctx, huginn.CredentialName, huginn.Sink{BaseURL: h.URL, Token: "trigger-token"}); err != nil {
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
	each(t, func(e *env) {
		t := e.t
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
	})
}

func TestHuginnSinkDeliversOnceWithIdempotencyKey(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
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
			r[0].key != "gna:personal:gmail:billing:thread-a:"+id {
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
	})
}

func TestFailedDeliveryRetriesWithTheSameKey(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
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
		e.tick(events(0))
		r := h.requests()
		if len(r) != 2 || r[0].key != r[1].key {
			t.Fatalf("requests = %+v", r)
		}
		if got := e.events(); got[0].Status != store.StatusDelivered || got[0].Attempts != 2 {
			t.Fatalf("event = %+v", got[0])
		}
	})
}
