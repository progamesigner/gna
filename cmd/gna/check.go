package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
)

// oneLine keeps a detail on one table row.
func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// subscriptionCheck validates every active subscription as a reload would, and says
// where its events would go. It starts nothing and records nothing.
func (a *app) subscriptionCheck(ctx context.Context, out io.Writer) error {
	m, _ := a.pipeline()
	p, err := m.Plan(ctx)
	if err != nil {
		return err
	}
	sinks, err := a.db.Sinks(ctx)
	if err != nil {
		return err
	}
	urls := map[string]string{}
	for _, k := range sinks {
		urls[k.Identity+":"+k.Trigger] = k.BaseURL
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "STATE\tSUBSCRIPTION\tDETAIL")
	for _, s := range p.Running() {
		mode := "shadow (no sink for this identity and trigger)"
		if url, ok := urls[s.Identity+":"+s.Trigger]; ok {
			mode = "huginn " + url
		}
		fmt.Fprintf(w, "ok\t%s\t%s %s %s trigger=%s: %s\n", s.Key(), s.Source, s.Account, s.Filter, s.Trigger, mode)
	}
	paused := p.Paused()
	for _, key := range slices.Sorted(maps.Keys(paused)) {
		fmt.Fprintf(w, "paused\t%s\t%s\n", key, oneLine(paused[key].Detail))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if len(paused) > 0 {
		return fmt.Errorf("%d of %d active subscription(s) would not run", len(paused), len(paused)+len(p.Running()))
	}
	return nil
}

// poll reads each runnable subscription once and prints what a tick would record. It
// never moves a cursor, records an event or calls a sink.
func (a *app) poll(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("poll", flag.ContinueOnError)
	once := fs.Bool("once", false, "read each subscription once")
	dry := fs.Bool("dry-run", false, "move no cursor and send nothing")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if !*once || !*dry {
		return errors.New("usage: gna poll --once --dry-run (serve does the real polling)")
	}
	m, d := a.pipeline()
	p, err := m.Plan(ctx)
	if err != nil {
		return err
	}
	failed := 0
	for _, s := range p.Running() {
		preview, err := d.DryRun(ctx, s)
		switch {
		case err != nil:
			failed++
			fmt.Fprintf(out, "%s: FAIL %s\n", s.Key(), oneLine(err.Error()))
		case preview.Baseline:
			fmt.Fprintf(out, "%s: no cursor yet; serve would record position %s as the baseline and report nothing\n", s.Key(), preview.Position)
		default:
			fmt.Fprintf(out, "%s: position %s, %d event(s) would be recorded\n", s.Key(), preview.Position, len(preview.Events))
			for _, e := range preview.Events {
				fmt.Fprintf(out, "  %s %s object=%s items=%s\n", e.Status, e.Trigger, e.ObjectID, strings.Join(e.ItemIDs, ","))
			}
		}
	}
	fmt.Fprintf(out, "Dry run: %d read, %d failed, %d paused (see gna subscription check); no cursor moved, nothing sent.\n",
		len(p.Running()), failed, len(p.Paused()))
	if failed > 0 {
		return fmt.Errorf("%d subscription(s) failed to read", failed)
	}
	return nil
}
