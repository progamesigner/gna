package main

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Coverage is the share of minutes in no gap, however the gaps overlap, so it stays within
// 0% and 100%, and any gap keeps it under 100%.
func TestCoverageIsTheShareOfMinutesInNoGap(t *testing.T) {
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	at := func(minute int) time.Time { return start.Add(time.Duration(minute) * time.Minute) }
	for seed := range uint64(3000) {
		r := rand.New(rand.NewPCG(seed, 4))
		from, now := r.IntN(100), 200+r.IntN(100)
		to := from + 1 + r.IntN(now-from)
		tracked := r.IntN(250)
		record := store.SubscriptionRecord{Status: subscription.StatusActive, TrackedSince: at(tracked)}
		cursor := &store.Cursor{SyncedAt: at(now - r.IntN(9))}
		missing := map[int]bool{}
		first := tracked
		var outages []store.Outage
		begin := 0
		for range r.IntN(8) {
			begin += r.IntN(60)
			end := begin + r.IntN(80)
			outages = append(outages, store.Outage{StartedAt: at(begin), EndedAt: at(end), Causes: []string{"read_failed"}, Recovered: store.RecoveredAll})
			first = min(first, begin)
			for m := begin; m < end; m++ {
				missing[m] = true
			}
		}
		for m := range first {
			missing[m] = true
		}
		n := 0
		for m := from; m < to; m++ {
			if missing[m] {
				n++
			}
		}
		c := report(record, cursor, outages, at(from), at(to), at(now), 10*time.Minute)
		hundredths := (to - from - n) * 10000 / (to - from)
		if len(c.gaps) > 0 {
			hundredths = min(hundredths, 9999)
		}
		if want := fmt.Sprintf("%d.%02d%%", hundredths/100, hundredths%100); c.covered() != want {
			t.Fatalf("seed %d: covered %s, want %s; %+v", seed, c.covered(), want, c)
		}
		if n > 0 && len(c.gaps) == 0 || c.longest() > c.period {
			t.Fatalf("seed %d: %+v", seed, c)
		}
	}
}
