package store_test

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

// A known loss is recorded whatever the clock did meanwhile, dated by the clock as it is now.
func TestALossIsRecordedWhenTheClockDidNotAdvance(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		for i, step := range []time.Duration{0, -time.Second, -time.Minute, -48 * time.Hour} {
			sub := storetest.Subscription(t, db, "personal", "s"+strconv.Itoa(i), "me@example.com", "L", "t")
			if err := db.PutCursor(ctx, sub, "1", at(0)); err != nil {
				t.Fatal(err)
			}
			now := at(0).Add(step)
			loss := store.Loss{Cause: store.CauseCursorExpired, Recovered: store.RecoveredNone}
			if _, err := db.Record(ctx, sub, nil, "2", now, store.StatusShadow, loss); err != nil {
				t.Fatal(err)
			}
			r, err := db.SubscriptionByID(ctx, sub.ID)
			if err != nil {
				t.Fatal(err)
			}
			r.Spec, _ = subscription.EncodeSpec("label", "other")
			if r, err = db.UpdateSubscription(ctx, r); err != nil {
				t.Fatal(err)
			}
			if sub, err = r.Subscription("label"); err != nil {
				t.Fatal(err)
			}
			if err := db.PutCursor(ctx, sub, "3", now.Add(step)); err != nil {
				t.Fatal(err)
			}
			got, err := db.Outages(ctx, sub.ID, now.Add(step-time.Hour), at(60))
			if err != nil || len(got) != 2 {
				t.Fatalf("step %v: outages = %+v, %v", step, got, err)
			}
			for _, cause := range []string{store.CauseCursorExpired, store.CauseChanged} {
				i := slices.IndexFunc(got, func(o store.Outage) bool { return slices.Contains(o.Causes, cause) })
				if i >= 0 && (got[i].RecoveredItems != nil) != (cause == store.CauseCursorExpired) {
					t.Fatalf("unexpected measurement for %s", cause)
				}
				if i < 0 || got[i].Recovered != store.RecoveredNone || got[i].EndedAt.After(now) {
					t.Fatalf("step %v: no %s in %+v", step, cause, got)
				}
			}
		}
	})
}

// After the clock went back, a failing subscription must not look fine until it catches up.
func TestAClockThatWentBackDoesNotHideAnOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		if err := db.PutCursor(ctx, sub, "1", at(600)); err != nil {
			t.Fatal(err)
		}
		for _, minute := range []int{0, 1, 2} {
			if err := db.Stall(ctx, sub.ID, store.CauseReadFailed, "HTTP 500", at(minute)); err != nil {
				t.Fatal(err)
			}
		}
		got := outages(t, db, sub.ID)
		if len(got) != 1 || !got[0].EndedAt.IsZero() || got[0].StartedAt.After(at(0)) || !slices.Contains(got[0].Causes, store.CauseReadFailed) {
			t.Fatalf("outages = %+v", got)
		}
		// A second step back moves the start with it, so the outage stays in the past.
		if err := db.Stall(ctx, sub.ID, store.CauseReadFailed, "HTTP 500", at(-60)); err != nil {
			t.Fatal(err)
		}
		if got = outages(t, db, sub.ID); len(got) != 1 || got[0].StartedAt.After(at(-60)) {
			t.Fatalf("outages = %+v", got)
		}
	})
}

// Whatever the clock does: every sync that lost changes ends an outage that says so, no
// outage ends before it starts or starts in the future when written, and one at most is open.
func TestOutagesSurviveAnyClock(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		for seed := range uint64(6) {
			r := rand.New(rand.NewPCG(seed, 2))
			sub := storetest.Subscription(t, db, "personal", "c"+strconv.Itoa(int(seed)), "me@example.com", "L", "t")
			now, last := at(100_000), time.Time{}
			for i := range 50 {
				step := time.Duration(r.IntN(14*60)) * time.Second
				switch r.IntN(6) {
				case 0:
					step = -time.Duration(r.IntN(120)) * time.Second
				case 1:
					step = -time.Duration(r.IntN(3000)) * time.Minute
				case 2:
					step = 0
				}
				now = now.Add(step)
				if r.IntN(3) == 0 {
					if err := db.Stall(ctx, sub.ID, store.CauseReadFailed, "x", now); err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
				} else {
					var losses []store.Loss
					if r.IntN(3) == 0 {
						losses = []store.Loss{{Cause: store.CauseCursorExpired, Recovered: store.RecoveredNewMail}}
					}
					if _, err := db.Record(ctx, sub, nil, "1", now, store.StatusShadow, losses...); err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
					if len(losses) > 0 && !last.IsZero() || !last.IsZero() && (now.Sub(last) > 10*time.Minute || last.Sub(now) > time.Minute) {
						got, err := db.Outages(ctx, sub.ID, now, now)
						if err != nil || !slices.ContainsFunc(got, func(o store.Outage) bool {
							return o.EndedAt.Equal(now) && (len(losses) == 0 || slices.Contains(o.Causes, store.CauseCursorExpired))
						}) {
							t.Fatalf("seed %d, step %d: %v after %v, losses %v, not in %+v, %v", seed, i, now, last, losses, got, err)
						}
					}
					last = now
				}
				all, err := db.Outages(ctx, sub.ID, at(-1_000_000), at(1_000_000))
				if err != nil {
					t.Fatal(err)
				}
				open := 0
				for _, o := range all {
					if o.EndedAt.IsZero() {
						open++
						if o.StartedAt.After(now) {
							t.Fatalf("seed %d: open outage starts in the future of %v: %+v", seed, now, o)
						}
					} else if o.EndedAt.Before(o.StartedAt) {
						t.Fatalf("seed %d: %+v", seed, o)
					}
				}
				if open > 1 {
					t.Fatalf("seed %d: %d open", seed, open)
				}
			}
		}
	})
}

// An event's details depend on its messages, not on the order their changes came in; its
// items and key do keep that order.
func TestDetailsDoNotDependOnTheOrderOfChanges(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		for seed := range uint64(300) {
			r := rand.New(rand.NewPCG(seed, 3))
			changes := make([]store.Change, 1+r.IntN(6))
			var want *store.Change
			for i := range changes {
				c := &changes[i]
				*c = store.Change{Item: "m" + strconv.Itoa(i), Object: "t", Details: store.Details{Sender: strconv.Itoa(i),
					AutoReply: []string{store.AutoReplyYes, store.AutoReplyNo, store.AutoReplyUnknown}[r.IntN(3)]}}
				if r.IntN(5) > 0 {
					c.ReceivedAt = at(r.IntN(4))
				}
				person, best := c.AutoReply != store.AutoReplyYes, want != nil && want.AutoReply != store.AutoReplyYes
				// Later items have the greater ids here, so a tie goes to the later one.
				if want == nil || person && !best || person == best && !c.ReceivedAt.Before(want.ReceivedAt) {
					want = c
				}
			}
			expect := *want
			r.Shuffle(len(changes), func(i, j int) { changes[i], changes[j] = changes[j], changes[i] })
			got, err := db.Preview(t.Context(), sub, changes, "1", store.StatusShadow)
			if err != nil || len(got) != 1 {
				t.Fatalf("%+v, %v", got, err)
			}
			if got[0].Details != expect.Details {
				t.Fatalf("seed %d: %+v gave %+v, want %+v", seed, changes, got[0].Details, expect.Details)
			}
			last := changes[len(changes)-1].Item
			if len(got[0].ItemIDs) != len(changes) || got[0].ItemIDs[len(changes)-1] != last ||
				got[0].IdempotencyKey != "gna:personal:gmail:billing:"+strconv.FormatInt(sub.ID, 10)+":t:"+last {
				t.Fatalf("seed %d: %+v", seed, got[0])
			}
		}
	})
}

// Every sync here is an hour after the one before, so it moves the cursor and ends an outage
// together. A reader that sees one without the other would count that hour twice.
func TestHealthIsOneSnapshotWhilePollsGoOn(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db, reader := storetest.Open(t, dsn), storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		if err := db.PutCursor(ctx, sub, "0", at(0)); err != nil {
			t.Fatal(err)
		}
		const syncs = 150
		done := make(chan error, 1)
		go func() {
			for i := 1; i <= syncs; i++ {
				if _, err := db.Record(ctx, sub, nil, "1", at(i*60), store.StatusShadow); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
		for reads, running := 0, true; running || reads == 0; reads++ {
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				running = false
			default:
			}
			got, err := reader.Health(ctx, "personal", at(0))
			if err != nil || len(got) != 1 {
				t.Fatalf("%+v, %v", got, err)
			}
			h, last := got[0], at(0)
			if n := len(h.Outages); n > 0 {
				last = h.Outages[n-1].EndedAt
			}
			if !h.Cursor.SyncedAt.Equal(last) || !h.Cursor.SyncedAt.Equal(at(60*len(h.Outages))) {
				t.Fatalf("read %d: cursor at %v with %d outages, the last ending %v", reads, h.Cursor.SyncedAt, len(h.Outages), last)
			}
		}
	})
}

func TestHealthKeepsIdentitiesApart(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		storetest.Subscription(t, db, "company", "billing", "work@example.com", "L", "t")
		for identity, want := range map[string]int{"personal": 1, "company": 1, "other": 0, "": 2} {
			got, err := db.Health(t.Context(), identity, at(0))
			if err != nil || len(got) != want || want == 1 && got[0].Identity != identity {
				t.Fatalf("%q: %+v, %v", identity, got, err)
			}
		}
	})
}
