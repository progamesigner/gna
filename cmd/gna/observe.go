package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// The commands here only read what serve recorded, so Shadow mode can be watched.

func (a *app) status(ctx context.Context, out io.Writer) error {
	records, err := a.db.Subscriptions(ctx, "", subscription.StatusActive, subscription.StatusDisabled)
	if err != nil {
		return err
	}
	counts, err := a.db.EventCounts(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "Subscriptions:")
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "SUBSCRIPTION\tSTATUS\tCONNECTOR\tSPEC\tPOSITION\tSYNCED\tSHADOW\tPENDING\tDELIVERED\tFAILED")
	for _, r := range records {
		position, synced := "-", "-"
		c, err := a.db.Cursor(ctx, r.ID)
		if err != nil {
			return err
		}
		if c != nil {
			position, synced = c.Position, c.SyncedAt.Format(time.RFC3339)
		}
		n := counts[r.ID]
		fmt.Fprintf(w, "%s:%s\t%s\t%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\n", r.Identity, r.Slug, r.Status, r.ConnectorRef, r.Spec,
			position, synced, n[store.StatusShadow], n[store.StatusPending], n[store.StatusDelivered], n[store.StatusFailed])
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nSinks:")
	if err := a.sinkList(ctx, out); err != nil {
		return err
	}
	connectors, err := a.db.Connectors(ctx)
	if err != nil {
		return err
	}
	byStatus := map[string]int{}
	for _, c := range connectors {
		byStatus[c.Status]++
	}
	fmt.Fprintf(out, "\nConnectors: %d active, %d revoked, %d removed (gna connector list)\n",
		byStatus[store.ConnectorActive], byStatus[store.ConnectorRevoked], byStatus[store.ConnectorRemoved])
	watches, err := a.db.GmailWatches(ctx, "")
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nWatches:")
	if len(watches) == 0 {
		push, err := a.db.HasCredential(ctx, pubsub.CredentialName)
		if err != nil {
			return err
		}
		if push {
			fmt.Fprintln(out, "No Gmail watches yet: `gna serve` registers one for each account "+
				"with an active Gmail subscription.")
		} else {
			fmt.Fprintln(out, "No Gmail watches (polling-only mode).")
		}
		return nil
	}
	return a.writeWatches(out, watches, true)
}

func (a *app) writeWatches(out io.Writer, watches []store.GmailWatch, includeIdentity bool) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if includeIdentity {
		fmt.Fprintln(w, "CONNECTOR\tIDENTITY\tSTATE\tEXPIRES\tRENEWED\tLAST ERROR")
	} else {
		fmt.Fprintln(w, "CONNECTOR\tSTATE\tEXPIRES\tRENEWED\tLAST ERROR")
	}
	now := a.clock()
	for _, gw := range watches {
		exp, ren := "-", "-"
		if !gw.ExpiresAt.IsZero() {
			exp = gw.ExpiresAt.UTC().Format(time.RFC3339)
		}
		if !gw.RenewedAt.IsZero() {
			ren = gw.RenewedAt.UTC().Format(time.RFC3339)
		}
		if includeIdentity {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", gw.Ref(), gw.Identity, gw.State(now, gmail.WatchWarnBefore), exp, ren, oneLine(gw.LastError))
		} else {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", gw.Ref(), gw.State(now, gmail.WatchWarnBefore), exp, ren, oneLine(gw.LastError))
		}
	}
	return w.Flush()
}

func limitFlag(fs *flag.FlagSet) *int {
	return fs.Int("limit", 20, "show at most this many, newest first")
}

func checkLimit(n int) error {
	if n <= 0 {
		return errors.New("--limit must be positive")
	}
	return nil
}

func (a *app) events(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	var f store.EventFilter
	fs.StringVar(&f.Identity, "identity", "", "only this identity")
	fs.StringVar(&f.Slug, "subscription", "", "only subscriptions with this slug")
	fs.StringVar(&f.Status, "status", "", "only shadow, pending, delivered or failed")
	limit := limitFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := checkLimit(*limit); err != nil {
		return err
	}
	events, err := a.db.RecentEvents(ctx, f, *limit)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tCREATED\tSUBSCRIPTION\tSTATUS\tTRIGGER\tACCOUNT\tOBJECT\tITEMS\tATTEMPTS\tLAST ERROR\tRECEIVED\tAUTO REPLY\tSENDER\tSUBJECT")
	for _, e := range events {
		received := "-"
		if !e.ReceivedAt.IsZero() {
			received = e.ReceivedAt.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(w, "%d\t%s\t%s:%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\n", e.ID, e.CreatedAt.Format(time.RFC3339),
			e.Identity, e.Subscription, e.Status, e.Trigger, e.Account, e.ObjectID, strings.Join(e.ItemIDs, ","),
			e.Attempts, oneLine(e.LastError), received, e.AutoReply, e.Sender, e.Subject)
	}
	return w.Flush()
}

func (a *app) notices(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("notices", flag.ContinueOnError)
	identity := fs.String("identity", "", "only this identity")
	limit := limitFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := checkLimit(*limit); err != nil {
		return err
	}
	notices, err := a.db.RecentNotices(ctx, *identity, *limit)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "AT\tIDENTITY\tKIND\tSUBJECT\tDETAIL")
	for _, n := range notices {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", n.At.Format(time.RFC3339), n.Identity, n.Kind, n.Subject, oneLine(n.Detail))
	}
	return w.Flush()
}
