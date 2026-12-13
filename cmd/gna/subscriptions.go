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
	"time"

	"github.com/progamesigner/gna/internal/manage"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

func (a *app) manage() *manage.Service { return &manage.Service{Store: a.db, Sources: a.sources()} }

// subscriptionFields are the flags that describe what a subscription watches. Each
// source's filter key is its own flag, e.g. --label for Gmail.
type subscriptionFields struct {
	account, trigger, source string
	filters                  map[string]*string
}

func (a *app) fieldFlags(fs *flag.FlagSet, defaultSource string) *subscriptionFields {
	f := &subscriptionFields{filters: map[string]*string{}}
	fs.StringVar(&f.account, "account", "", "the account to read, through its connector")
	fs.StringVar(&f.trigger, "trigger", "", "Huginn trigger name for the events")
	fs.StringVar(&f.source, "source", defaultSource, "what to watch: "+strings.Join(slices.Sorted(maps.Keys(filterKeys(a.sources()))), ", "))
	for name, key := range filterKeys(a.sources()) {
		if _, ok := f.filters[key]; !ok {
			f.filters[key] = fs.String(key, "", fmt.Sprintf("the %s filter (spec key %q)", name, key))
		}
	}
	return f
}

// fields reads the flags for a subscription of source src.
func (a *app) fields(f *subscriptionFields, src string) manage.Fields {
	out := manage.Fields{Account: f.account, Trigger: f.trigger}
	if key, ok := filterKeys(a.sources())[src]; ok {
		out.Filter = *f.filters[key]
	}
	return out
}

func (a *app) subscriptionAdd(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("subscription add", flag.ContinueOnError)
	identity := fs.String("identity", "", "the identity that owns the subscription")
	slug := fs.String("slug", "", "the subscription's name within its identity")
	disabled := fs.Bool("disabled", false, "store it without running it")
	f := a.fieldFlags(fs, "gmail")
	if err := fs.Parse(args); err != nil {
		return err
	}
	created, err := a.manage().Create(ctx, *identity, *slug, f.source, a.fields(f, f.source), *disabled, store.ManagedByCLI)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Added %s:%s (%s, version %d).\n", created.Identity, created.Slug, created.Status, created.Version)
	return nil
}

// target parses IDENTITY:SLUG.
func target(name string) (identity, slug string, err error) {
	identity, slug, ok := strings.Cut(name, ":")
	if !ok {
		return "", "", fmt.Errorf("%q is not IDENTITY:SLUG", name)
	}
	return identity, slug, nil
}

func splitTarget(fs *flag.FlagSet, args []string) (string, error) {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") {
		return "", fmt.Errorf("usage: gna %s IDENTITY:SLUG [flags]", fs.Name())
	}
	return args[0], fs.Parse(args[1:])
}

func (a *app) subscriptionUpdate(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("subscription update", flag.ContinueOnError)
	ifVersion := fs.Int("if-version", 0, "fail unless the subscription is still at this version")
	f := a.fieldFlags(fs, "")
	name, err := splitTarget(fs, args)
	if err != nil {
		return err
	}
	identity, slug, err := target(name)
	if err != nil {
		return err
	}
	current, err := a.manage().Get(ctx, identity, slug, 0)
	if err != nil {
		return err
	}
	if f.source != "" && f.source != current.Source {
		return errors.New("--source cannot change; archive the subscription and add a new one")
	}
	updated, err := a.manage().Update(ctx, identity, slug, *ifVersion, a.fields(f, current.Source))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Updated %s to version %d.\n", name, updated.Version)
	return nil
}

func (a *app) subscriptionSetStatus(ctx context.Context, verb string, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("subscription "+verb, flag.ContinueOnError)
	ifVersion := fs.Int("if-version", 0, "fail unless the subscription is still at this version")
	name, err := splitTarget(fs, args)
	if err != nil {
		return err
	}
	identity, slug, err := target(name)
	if err != nil {
		return err
	}
	status := map[string]string{"enable": subscription.StatusActive, "disable": subscription.StatusDisabled,
		"archive": subscription.StatusArchived}[verb]
	updated, err := a.manage().SetStatus(ctx, identity, slug, *ifVersion, status)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s is %s (version %d).\n", name, updated.Status, updated.Version)
	return nil
}

func (a *app) subscriptionList(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("subscription list", flag.ContinueOnError)
	identity := fs.String("identity", "", "only this identity")
	all := fs.Bool("all", false, "include archived subscriptions")
	if err := fs.Parse(args); err != nil {
		return err
	}
	statuses := []string{subscription.StatusActive, subscription.StatusDisabled}
	if *all {
		statuses = nil
	}
	records, err := a.db.Subscriptions(ctx, *identity, statuses...)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "SUBSCRIPTION\tSTATUS\tVERSION\tSOURCE\tCONNECTOR\tSPEC\tROUTE\tMANAGED BY\tUPDATED")
	for _, r := range records {
		fmt.Fprintf(w, "%s:%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\n", r.Identity, r.Slug, r.Status, r.Version, r.Source,
			r.ConnectorRef, r.Spec, r.RouteConfig, r.ManagedBy, r.UpdatedAt.Format(time.RFC3339))
	}
	return w.Flush()
}
