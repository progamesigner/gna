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

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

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

// connector finds the connector an account is read through, for a source.
func (a *app) connectorFor(ctx context.Context, src, account string) (store.Connector, error) {
	s, ok := a.sources()[src]
	if !ok {
		_, err := subscription.FilterKey(filterKeys(a.sources()), src)
		return store.Connector{}, err
	}
	c, err := a.db.Connector(ctx, store.ConnectorRef(s.Connector(), account))
	if errors.Is(err, store.ErrNotFound) {
		return c, fmt.Errorf("no %s connector for %s; run `gna connector add %s` first", s.Connector(), account, s.Connector())
	}
	return c, err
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
	if err := subscription.ValidateIdentity(*identity); err != nil {
		return fmt.Errorf("--identity: %w", err)
	}
	if err := subscription.ValidateSlug(*slug); err != nil {
		return fmt.Errorf("--slug %w", err)
	}
	r := store.SubscriptionRecord{Identity: *identity, Slug: *slug, Source: f.source, Status: subscription.StatusActive,
		ManagedBy: store.ManagedByCLI}
	if *disabled {
		r.Status = subscription.StatusDisabled
	}
	if err := a.applyFields(ctx, &r, f, true); err != nil {
		return err
	}
	created, err := a.db.CreateSubscription(ctx, r)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Added %s:%s (%s, version %d).\n", created.Identity, created.Slug, created.Status, created.Version)
	return nil
}

// applyFields sets the record's connector, spec and route from the flags that were
// given; all of them are required for a new record.
func (a *app) applyFields(ctx context.Context, r *store.SubscriptionRecord, f *subscriptionFields, all bool) error {
	if f.source != r.Source {
		return errors.New("--source cannot change; archive the subscription and add a new one")
	}
	key, err := subscription.FilterKey(filterKeys(a.sources()), r.Source)
	if err != nil {
		return err
	}
	if all || f.account != "" {
		if f.account == "" {
			return errors.New("--account is required")
		}
		c, err := a.connectorFor(ctx, r.Source, f.account)
		if err != nil {
			return err
		}
		if c.Identity != r.Identity {
			return fmt.Errorf("connector %s belongs to identity %s, not %s", c.Ref(), c.Identity, r.Identity)
		}
		r.ConnectorID = c.ID
	}
	if filter := *f.filters[key]; all || filter != "" {
		if filter == "" {
			return fmt.Errorf("--%s is required", key)
		}
		if r.Spec, err = subscription.EncodeSpec(key, filter); err != nil {
			return err
		}
		r.SpecVersion = subscription.SpecVersion
	}
	if all || f.trigger != "" {
		if r.RouteConfig, err = subscription.EncodeRoute(f.trigger); err != nil {
			return fmt.Errorf("--%w", err)
		}
	}
	return nil
}

// target parses IDENTITY:SLUG and reads that subscription, checking --if-version.
func (a *app) target(ctx context.Context, name string, ifVersion int) (store.SubscriptionRecord, error) {
	identity, slug, ok := strings.Cut(name, ":")
	if !ok {
		return store.SubscriptionRecord{}, fmt.Errorf("%q is not IDENTITY:SLUG", name)
	}
	r, err := a.db.SubscriptionBySlug(ctx, identity, slug)
	if errors.Is(err, store.ErrNotFound) {
		return r, fmt.Errorf("no subscription %s", name)
	}
	if err == nil && ifVersion != 0 && r.Version != ifVersion {
		return r, fmt.Errorf("%s is at version %d, not %d: %w", name, r.Version, ifVersion, store.ErrConflict)
	}
	return r, err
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
	r, err := a.target(ctx, name, *ifVersion)
	if err != nil {
		return err
	}
	if f.source == "" {
		f.source = r.Source
	}
	if err := a.applyFields(ctx, &r, f, false); err != nil {
		return err
	}
	updated, err := a.db.UpdateSubscription(ctx, r)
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
	r, err := a.target(ctx, name, *ifVersion)
	if err != nil {
		return err
	}
	r.Status = map[string]string{"enable": subscription.StatusActive, "disable": subscription.StatusDisabled,
		"archive": subscription.StatusArchived}[verb]
	updated, err := a.db.UpdateSubscription(ctx, r)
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
