package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// causeNoRecord is the time before the first sync on record. It is worked out, not stored.
const causeNoRecord = "no_record"

type gap struct {
	store.Outage
	// start and within are the part inside the period.
	start  time.Time
	within time.Duration
}

// coverage is how one subscription did over a period.
type coverage struct {
	name, account, state string
	// lastSync is zero before the first one.
	lastSync time.Time
	period   time.Duration
	gaps     []gap
}

// covered is the share of the period in no gap. Gaps can overlap when the clock went back,
// so each moment counts once. It is rounded down, and any gap shows as less than 100%.
func (c coverage) covered() string {
	gaps := slices.SortedFunc(slices.Values(c.gaps), func(a, b gap) int { return a.start.Compare(b.start) })
	var missing time.Duration
	var until time.Time
	for _, g := range gaps {
		start, end := g.start, g.start.Add(g.within)
		if start.Before(until) {
			start = until
		}
		if end.After(start) {
			missing += end.Sub(start)
			until = end
		}
	}
	hundredths := (c.period - missing).Microseconds() * 10000 / max(c.period.Microseconds(), 1)
	if len(c.gaps) > 0 {
		hundredths = min(hundredths, 9999)
	}
	return fmt.Sprintf("%d.%02d%%", hundredths/100, hundredths%100)
}

func (c coverage) longest() time.Duration {
	var d time.Duration
	for _, g := range c.gaps {
		d = max(d, g.within)
	}
	return d
}

// report works out r's coverage of from to to, which must not be after now. It adds what
// is not in the outages: time before the first sync, and an outage nobody recorded yet.
func report(r store.SubscriptionRecord, cursor *store.Cursor, outages []store.Outage, from, to, now time.Time, threshold time.Duration) coverage {
	c := coverage{name: r.Identity + ":" + r.Slug, account: r.Account, state: "ok", period: to.Sub(from)}
	if cursor != nil {
		c.lastSync = cursor.SyncedAt
	}
	open := false
	for _, o := range outages {
		if o.EndedAt.IsZero() {
			open = true
			if cursor == nil && !r.TrackedSince.IsZero() {
				c.lastSync = o.StartedAt // disabling cleared the cursor
			}
		}
	}
	if !open && cursor != nil && store.Overdue(cursor.SyncedAt, now, threshold) {
		open = true
		cause := store.CauseNoPoll
		if store.ClockWentBack(cursor.SyncedAt, now) {
			cause = store.CauseClockBack
		}
		outages = append(slices.Clone(outages), store.Outage{StartedAt: cursor.SyncedAt, Causes: []string{cause}})
	}
	switch {
	case r.Status == subscription.StatusDisabled:
		c.state = subscription.StatusDisabled
	case open:
		c.state = "failing"
	case r.TrackedSince.IsZero():
		c.state = "waiting"
	}

	known := r.TrackedSince
	if known.IsZero() {
		known = to
	}
	if len(outages) > 0 && outages[0].StartedAt.Before(known) {
		known = outages[0].StartedAt
	}
	if known.After(from) {
		outages = append([]store.Outage{{StartedAt: from, EndedAt: known, Causes: []string{causeNoRecord}, Recovered: store.RecoveredNone}}, outages...)
	}
	for _, o := range outages {
		start, end := o.StartedAt, o.EndedAt
		// An outage without a length is one the clock could not measure.
		instant := end.Equal(start)
		if start.After(now) && !to.Before(now) {
			start, end, instant = to, to, true // dated by a clock that has gone back since
		}
		if end.IsZero() || end.After(to) {
			end = to
		}
		if start.Before(from) {
			start = from
		}
		if d := end.Sub(start); d > 0 || d == 0 && instant {
			c.gaps = append(c.gaps, gap{o, start, d})
		}
	}
	return c
}

// mailState says what became of the mail of an outage.
func mailState(o store.Outage) string {
	switch o.Recovered {
	case store.RecoveredAll:
		return "late"
	case store.RecoveredNewMail:
		return "new mail late, labels on older mail may be missing"
	case store.RecoveredNone:
		return "may be missing"
	}
	return "not known yet"
}

// parseTime reads a UTC date or an RFC 3339 time.
func parseTime(name, v string, fallback time.Time) (time.Time, error) {
	if v == "" {
		return fallback, nil
	}
	if t, err := time.Parse(time.DateOnly, v); err == nil {
		return t, nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return t, fmt.Errorf("--%s must be a date such as 2026-12-24 (UTC) or a time such as 2026-12-24T08:00:00+08:00", name)
	}
	return t.UTC(), nil
}

// health shows how much of a period each subscription was polled, and every gap in it.
// It reads only the database, so it also works while serve is down.
func (a *app) health(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
	identity := fs.String("identity", "", "only this identity")
	fromFlag := fs.String("from", "", "start of the period (default 7 days before its end)")
	toFlag := fs.String("to", "", "end of the period (default now)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return errors.New("usage: gna health [--identity NAME] [--from TIME] [--to TIME]")
	}
	now := a.clock()
	to, err := parseTime("to", *toFlag, now)
	if err != nil {
		return err
	}
	if to.After(now) {
		to = now
	}
	from, err := parseTime("from", *fromFlag, to.Add(-7*24*time.Hour))
	if err != nil {
		return err
	}
	if !from.Before(to) {
		return errors.New("the period is empty: --from must be before --to and before now")
	}
	records, err := a.db.Health(ctx, *identity, from)
	if err != nil {
		return err
	}
	watches, err := a.db.GmailWatches(ctx, *identity)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s to %s\n\n", from.Format(time.RFC3339), to.Format(time.RFC3339))
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "SUBSCRIPTION\tACCOUNT\tSTATE\tLAST SYNC\tCOVERED\tGAPS\tLONGEST\tFALLBACK")
	var all []coverage
	for _, r := range records {
		c := report(r.SubscriptionRecord, r.Cursor, r.Outages, from, to, now, cmp.Or(a.db.OutageAfter, store.DefaultOutageAfter))
		all = append(all, c)
		last := "-"
		if !c.lastSync.IsZero() {
			last = c.lastSync.UTC().Format(time.RFC3339)
		}
		fallback := 0
		for _, cu := range r.Catchups {
			if !cu.RecordedAt.Before(from) && !cu.RecordedAt.After(to) {
				fallback += cu.Items
			}
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%d\n", c.name, c.account, c.state, last, c.covered(), len(c.gaps), c.longest().Round(time.Second), fallback)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nGaps:")
	fmt.Fprintln(w, "SUBSCRIPTION\tSTART\tEND\tIN PERIOD\tCAUSE\tMAIL\tDETAIL")
	for _, c := range all {
		for _, g := range c.gaps {
			end := "open"
			if !g.EndedAt.IsZero() {
				end = g.EndedAt.UTC().Format(time.RFC3339)
			}
			mail := mailState(g.Outage)
			if g.RecoveredItems != nil {
				mail += fmt.Sprintf(", recovered items: %d, missed: unknown", *g.RecoveredItems)
			}
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", c.name, g.StartedAt.UTC().Format(time.RFC3339), end,
				g.within.Round(time.Second), strings.Join(g.Causes, ","), mail, oneLine(g.Detail))
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if len(watches) > 0 {
		fmt.Fprintln(out, "\nWatches:")
		return a.writeWatches(out, watches, *identity == "")
	}
	return nil
}
