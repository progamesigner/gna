package detector_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/huginn"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
)

// pend records one pending event per name, as an earlier tick would have left them.
func (e *env) pend(names ...string) {
	e.t.Helper()
	cursor, err := e.db.Cursor(e.ctx, e.sub.ID)
	if err != nil {
		e.t.Fatal(err)
	}
	var changes []store.Change
	for _, n := range names {
		changes = append(changes, store.Change{Item: n, Object: n})
	}
	if _, err := e.db.Record(e.ctx, e.sub, changes, cursor.Position, time.Now(), store.StatusPending); err != nil {
		e.t.Fatal(err)
	}
}

// onGmail runs f each time a tick is about to read Gmail.
func (e *env) onGmail(f func()) {
	gm := *e.d.Sources["gmail"].(*gmail.Source)
	client := gm.Client
	gm.Client = func(account string) *gmail.Client { f(); return client(account) }
	e.d.Sources = map[string]source.Source{"gmail": &gm}
}

func objects(rs []received) []string {
	var out []string
	for _, r := range rs {
		out = append(out, r.body.Context.ObjectID)
	}
	return out
}

// An overloaded Huginn costs a tick one request, sent only after Gmail was read.
func TestUnavailableSinkCostsOneRequestAfterDetection(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			each(t, func(e *env) {
				t := e.t
				h := newFakeHuginn(t)
				h.set(status)
				e.useHuginn(h)
				e.tick(baseline)
				e.pend("1", "2", "3")
				e.gmail.Add("4", []string{label}, time.Time{})
				before := -1
				e.onGmail(func() { before = len(h.requests()) })
				e.tick(events(1))
				if got := objects(h.requests()); before != 0 || !slices.Equal(got, []string{"1"}) {
					t.Fatalf("%d requests before Gmail was read, %v in all; want 0 and only the oldest", before, got)
				}
				if got := e.events()[0]; got.Attempts != 1 || got.Status != store.StatusPending || got.LastError == "" {
					t.Fatalf("event = %+v", got)
				}

				h.set(http.StatusAccepted)
				e.d.DeliveryClock = func() time.Time { return time.Now().Add(time.Hour) }
				e.tick(events(0))
				if got := objects(h.requests()); !slices.Equal(got, []string{"1", "1", "2", "3", "4"}) {
					t.Fatalf("after recovery Huginn got %v", got)
				}
			})
		})
	}
}

// An answer about one event says nothing about the next, so it does not hold it back.
func TestRefusedEventDoesNotHoldBackTheOthers(t *testing.T) {
	for _, status := range []int{http.StatusUnprocessableEntity, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			each(t, func(e *env) {
				t := e.t
				refused := ""
				h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Idempotency-Key") == refused {
						w.WriteHeader(status)
						return
					}
					w.WriteHeader(http.StatusAccepted)
				}))
				t.Cleanup(h.Close)
				if err := e.db.PutSink(e.ctx, e.sub.Identity, e.sub.Trigger, huginn.Kind, h.URL, "trigger-token"); err != nil {
					t.Fatal(err)
				}
				e.d.Sink = huginn.FromStore(e.db, nil)
				e.tick(baseline)
				e.pend("1", "2")
				refused = e.events()[0].IdempotencyKey
				e.tick(events(0))
				if got := e.events(); got[0].Status != store.StatusPending || got[0].Attempts != 1 || got[1].Status != store.StatusDelivered {
					t.Fatalf("events = %+v", got)
				}
			})
		})
	}
}

type sinkFunc func(store.Event) error

func (f sinkFunc) Deliver(_ context.Context, e store.Event) error { return f(e) }

// A Huginn that accepts slowly gives way to the next poll. Nothing is lost or sent twice.
func TestSlowSinkYieldsToDetection(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		var sent []string
		e.d.Sink = func(context.Context, string, string) (detector.Sink, error) {
			return sinkFunc(func(ev store.Event) error {
				time.Sleep(2 * time.Millisecond)
				sent = append(sent, ev.ObjectID)
				return nil
			}), nil
		}
		e.d.DeliverFor = time.Millisecond
		e.tick(baseline)
		e.pend("1", "2")
		e.gmail.Add("3", []string{label}, time.Time{})
		e.tick(events(1))
		if !slices.Equal(sent, []string{"1"}) {
			t.Fatalf("one tick sent %v, want only the oldest", sent)
		}
		for range 3 {
			e.tick(events(0))
		}
		if !slices.Equal(sent, []string{"1", "2", "3"}) {
			t.Fatalf("sent %v", sent)
		}
	})
}

// Pending events still go out while Gmail cannot be read.
func TestPendingEventsAreSentWhileGmailFails(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		h := newFakeHuginn(t)
		e.useHuginn(h)
		e.tick(baseline)
		e.pend("1")
		e.gmail.FailNext(4, http.StatusInternalServerError, nil)
		var he *gmail.HTTPError
		if _, err := e.d.Tick(e.ctx, e.sub); !errors.As(err, &he) {
			t.Fatalf("err = %v, want Gmail's failure", err)
		}
		if got := objects(h.requests()); !slices.Equal(got, []string{"1"}) {
			t.Fatalf("Huginn got %v", got)
		}
	})
}

// After a subscription moves to a new trigger, the old one's slow sink does not block it.
func TestSlowSinkOfOneTriggerDoesNotStarveAnother(t *testing.T) {
	each(t, func(e *env) {
		t := e.t
		var sent []string
		e.d.Sink = func(_ context.Context, _, trigger string) (detector.Sink, error) {
			return sinkFunc(func(ev store.Event) error {
				sent = append(sent, ev.ObjectID)
				if trigger == "gmail-billing" {
					time.Sleep(2 * time.Millisecond)
					return detector.ErrUnavailable
				}
				return nil
			}), nil
		}
		e.d.DeliverFor = time.Millisecond
		e.tick(baseline)
		e.pend("old-1", "old-2")
		e.sub.Trigger = "gmail-moved"
		e.pend("new")
		e.tick(events(0))
		if !slices.Equal(sent, []string{"old-1", "new"}) {
			t.Fatalf("sent %v", sent)
		}
	})
}
