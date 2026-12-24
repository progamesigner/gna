package store_test

import (
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

var t0 = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func at(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

func outages(t *testing.T, db *store.Store, id int64) []store.Outage {
	t.Helper()
	out, err := db.Outages(t.Context(), id, t0.Add(-time.Hour), t0.Add(1000*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func wantOutage(t *testing.T, got store.Outage, start, end time.Time, causes ...string) {
	t.Helper()
	if !got.StartedAt.Equal(start) || !got.EndedAt.Equal(end) || !slices.Equal(got.Causes, causes) {
		t.Fatalf("outage = %+v, want %v to %v, %v", got, start, end, causes)
	}
}

func TestAnOutageIsOneRecordUntilTheNextSync(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		stall := func(minute int, cause, detail string) {
			t.Helper()
			if err := db.Stall(ctx, sub.ID, cause, detail, at(minute)); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.PutCursor(ctx, sub, "1", at(0)); err != nil {
			t.Fatal(err)
		}
		stall(9, store.CauseReadFailed, "HTTP 500")
		if got := outages(t, db, sub.ID); len(got) != 0 {
			t.Fatalf("below the threshold: %+v", got)
		}
		stall(11, store.CauseReadFailed, "HTTP 500")
		stall(12, store.CauseReadFailed, "HTTP 503")
		_ = db.Close()
		db = storetest.Open(t, dsn) // a restart in the middle
		stall(60, store.CauseNoPoll, "")
		stall(61, store.CauseAccessRevoked, strings.Repeat("é", 3000))
		got := outages(t, db, sub.ID)
		if len(got) != 1 || len([]rune(got[0].Detail)) > 500 {
			t.Fatalf("outages = %+v", got)
		}
		wantOutage(t, got[0], at(0), time.Time{}, store.CauseReadFailed, store.CauseAccessRevoked)

		if _, err := db.Record(ctx, sub, nil, "2", at(70), store.StatusShadow); err != nil {
			t.Fatal(err)
		}
		stall(75, store.CauseReadFailed, "HTTP 500")
		got = outages(t, db, sub.ID)
		if len(got) != 1 {
			t.Fatalf("outages = %+v", got)
		}
		wantOutage(t, got[0], at(0), at(70), store.CauseReadFailed, store.CauseAccessRevoked)
	})
}

// Nothing ran to notice the gap, so the sync that ends it records it.
func TestASyncRecordsTheGapBeforeIt(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		for _, minute := range []int{0, 5, 14, 74, 79} {
			if _, err := db.Record(ctx, sub, nil, "1", at(minute), store.StatusShadow); err != nil {
				t.Fatal(err)
			}
		}
		got := outages(t, db, sub.ID)
		if len(got) != 1 {
			t.Fatalf("outages = %+v", got)
		}
		wantOutage(t, got[0], at(14), at(74), store.CauseNoPoll)
	})
}

// A lost cursor cannot catch up, so its gap counts however short it is.
func TestShortGapsThatLoseTheCursorAreRecorded(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		now := time.Now().Truncate(time.Second)
		if err := db.PutCursor(ctx, sub, "1", now.Add(-4*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Record(ctx, sub, nil, "2", now.Add(-3*time.Minute), store.StatusShadow, store.Loss{Cause: store.CauseCursorExpired, Recovered: store.RecoveredNewMail}); err != nil {
			t.Fatal(err)
		}
		change := func(f func(*store.SubscriptionRecord)) subscription.Subscription {
			t.Helper()
			r, err := db.SubscriptionByID(ctx, sub.ID)
			if err != nil {
				t.Fatal(err)
			}
			f(&r)
			if r, err = db.UpdateSubscription(ctx, r); err != nil {
				t.Fatal(err)
			}
			s, err := r.Subscription("label")
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		s := change(func(r *store.SubscriptionRecord) { r.Spec, _ = subscription.EncodeSpec("label", "other") })
		if err := db.PutCursor(ctx, s, "3", now.Add(-2*time.Minute)); err != nil {
			t.Fatal(err)
		}
		change(func(r *store.SubscriptionRecord) { r.Status = subscription.StatusDisabled })
		if err := db.Stall(ctx, sub.ID, store.CauseReadFailed, "", now.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		s = change(func(r *store.SubscriptionRecord) { r.Status = subscription.StatusActive })
		if err := db.PutCursor(ctx, s, "4", now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		got, err := db.Outages(ctx, sub.ID, now.Add(-time.Hour), now.Add(time.Hour))
		if err != nil || len(got) != 3 {
			t.Fatalf("outages = %+v, %v", got, err)
		}
		wantOutage(t, got[0], now.Add(-4*time.Minute), now.Add(-3*time.Minute), store.CauseCursorExpired)
		wantOutage(t, got[1], now.Add(-3*time.Minute), now.Add(-2*time.Minute), store.CauseChanged)
		wantOutage(t, got[2], now.Add(-2*time.Minute), now.Add(time.Minute), store.CauseDisabled)
	})
}

func TestArchivingEndsAnOpenOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		if err := db.PutCursor(ctx, sub, "1", at(0)); err != nil {
			t.Fatal(err)
		}
		if err := db.Stall(ctx, sub.ID, store.CauseReadFailed, "", at(20)); err != nil {
			t.Fatal(err)
		}
		r, err := db.SubscriptionByID(ctx, sub.ID)
		if err != nil {
			t.Fatal(err)
		}
		r.Status = subscription.StatusArchived
		if _, err := db.UpdateSubscription(ctx, r); err != nil {
			t.Fatal(err)
		}
		if got, err := db.Outages(ctx, sub.ID, at(0), time.Now()); err != nil || len(got) != 1 || got[0].EndedAt.IsZero() {
			t.Fatalf("outages = %+v, %v", got, err)
		}
	})
}

// A subscription that never synced has no last success: its outage starts when it was set up.
func TestAFirstSyncThatNeverComesIsAnOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		now := time.Now()
		for _, d := range []time.Duration{time.Minute, 11 * time.Minute, 12 * time.Minute} {
			if err := db.Stall(t.Context(), sub.ID, store.CausePaused, "no connector", now.Add(d)); err != nil {
				t.Fatal(err)
			}
		}
		got, err := db.Outages(t.Context(), sub.ID, now.Add(-time.Hour), now.Add(time.Hour))
		if err != nil || len(got) != 1 || !got[0].EndedAt.IsZero() {
			t.Fatalf("outages = %+v, %v", got, err)
		}
	})
}

// Whatever happens in whatever order, including a clock that steps back: outages never
// overlap by more than that step, at most the last is open, and every gap between syncs over the threshold is in one.
func TestOutagesCoverEveryLongGapOnce(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		for seed := range uint64(15) {
			db := storetest.Open(t, dsn)
			ctx := t.Context()
			r := rand.New(rand.NewPCG(seed, 1))
			sub := storetest.Subscription(t, db, "personal", "s"+string(rune('a'+seed)), "me@example.com", "L", "t")
			var syncs []time.Time
			now := t0
			for range 60 {
				step := time.Duration(r.IntN(14)) * time.Minute
				if r.IntN(15) == 0 {
					step = -3 * time.Minute
				}
				now = now.Add(step)
				var err error
				switch r.IntN(4) {
				case 0, 1:
					err = db.Stall(ctx, sub.ID, []string{store.CauseReadFailed, store.CauseNoPoll, store.CausePaused}[r.IntN(3)], "x", now)
					if len(syncs) == 0 {
						continue
					}
				default:
					_, err = db.Record(ctx, sub, nil, "1", now, store.StatusShadow)
					syncs = append(syncs, now)
				}
				if err != nil {
					t.Fatalf("seed %d: %v", seed, err)
				}
			}
			got := outages(t, db, sub.ID)
			for i, o := range got {
				if open := o.EndedAt.IsZero(); open && i < len(got)-1 || !open && o.EndedAt.Before(o.StartedAt) ||
					i > 0 && o.StartedAt.Before(got[i-1].EndedAt.Add(-3*time.Minute)) {
					t.Fatalf("seed %d: outage %d of %d: %+v", seed, i, len(got), o)
				}
			}
			for i := 1; i < len(syncs); i++ {
				from, to := syncs[i-1], syncs[i]
				n := 0
				for _, o := range got {
					if o.StartedAt.Equal(from) && o.EndedAt.Equal(to) {
						n++
					}
				}
				if long := to.Sub(from) > 10*time.Minute; n > 1 || long && n == 0 {
					t.Fatalf("seed %d: gap %v to %v is in %d outages", seed, from, to, n)
				}
			}
			_ = db.Close()
		}
	})
}

// The reload that opens an outage and the poll that ends it can meet.
func TestStallAndSyncTogetherLeaveOneClosedOutage(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
		if err := db.PutCursor(ctx, sub, "1", at(0)); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 10; i++ {
			var wg sync.WaitGroup
			errs := make(chan error, 5)
			for range 4 {
				wg.Go(func() { errs <- db.Stall(ctx, sub.ID, store.CauseReadFailed, "x", at(i*20)) })
			}
			wg.Go(func() {
				_, err := db.Record(ctx, sub, nil, "1", at(i*20), store.StatusShadow)
				errs <- err
			})
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatal(err)
				}
			}
			got := outages(t, db, sub.ID)
			if len(got) != i || got[i-1].EndedAt.IsZero() {
				t.Fatalf("round %d: %+v", i, got)
			}
		}
	})
}
