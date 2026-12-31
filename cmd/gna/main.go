// Command gna watches external accounts for changes and records them as events
// (Shadow mode), or sends them to Huginn once a sink is set. Its subcommands store
// OAuth clients, account connectors and sink tokens, encrypted, in the database.
package main

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"golang.org/x/term"

	"github.com/progamesigner/gna/internal/config"
	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/huginn"
	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
	"github.com/progamesigner/gna/internal/watch"
)

var version = "dev"

const usage = `Usage: gna <command>

  version                                 print the build version
  serve                                   watch subscriptions (the default)
  key generate                            print a new GNA_SECRET_KEY
  google client set --id ID               store the Google OAuth client; reads the secret from stdin
  connector add google --identity NAME --account EMAIL [--scope gmail.metadata]... [--listen 127.0.0.1:PORT]
  connector list
  connector verify [REF]...               check every connector, or the ones named (e.g. google:me@example.com)
  connector remove REF
  gmail labels --account EMAIL            list the account's label ids, for --label
  gmail pubsub set --topic TOPIC --subscription SUBSCRIPTION
                                          enable Gmail Pub/Sub push hints; reads the service account JSON key from stdin
  gmail pubsub show                       show the configured Pub/Sub topic and subscription
  gmail pubsub remove                     disable Gmail Pub/Sub push hints (back to polling-only mode)
  subscription add --identity NAME --slug NAME --account EMAIL --label LABEL --trigger NAME [--disabled]
  subscription list [--identity NAME] [--all]
  subscription update IDENTITY:SLUG [--account EMAIL] [--label LABEL] [--trigger NAME] [--if-version N]
  subscription enable|disable|archive IDENTITY:SLUG [--if-version N]
  subscription check                      validate active subscriptions and show their sinks
  poll --once --dry-run                   read each subscription once; no cursor moves, nothing is sent
  status                                  subscriptions with cursors and event counts, sinks, connectors
  events [--identity NAME] [--subscription SLUG] [--status shadow|pending|delivered|failed] [--limit N]
  events retry --identity NAME --id ID
  notices [--identity NAME] [--limit N]
  health [--identity NAME] [--from TIME] [--to TIME]
                                          when polling worked and when it did not, for the last
                                          7 days or from TIME (2026-12-24 in UTC, or RFC 3339)
  sink set huginn --identity NAME --trigger NAME --url URL
                                          send that identity's events for that trigger to Huginn;
                                          reads the trigger token from stdin
  sink remove huginn --identity NAME --trigger NAME
                                          back to Shadow mode for that pair
  sink list

Settings: gna.yaml in the working directory, or the file GNA_CONFIG_FILE names.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		if len(os.Args) == 1 || os.Args[1] == "serve" {
			slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("cannot serve", "error", err)
		} else {
			fmt.Fprintln(os.Stderr, "gna:", err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	cmd := strings.Join(args[:min(len(args), 2)], " ")
	switch {
	case cmd == "version":
		fmt.Fprintln(out, version)
		return nil
	case len(args) == 0 || cmd == "serve":
		return serve(ctx)
	case cmd == "key generate":
		fmt.Fprintln(out, secret.NewKey())
		return nil
	case args[0] == "help" || args[0] == "-h" || args[0] == "--help" || cmd == "serve -h" || cmd == "serve --help":
		fmt.Fprint(out, usage)
		return nil
	case args[0] == "serve":
		return fmt.Errorf("serve takes no arguments, got %q; run gna --help", args[1:])
	}
	app, err := open()
	if err != nil {
		return err
	}
	defer app.db.Close()
	switch args[0] {
	case "poll":
		return app.poll(ctx, args[1:], out)
	case "status":
		return app.status(ctx, out)
	case "events":
		if cmd == "events retry" {
			return app.retryEvent(ctx, args[2:], out)
		}
		return app.events(ctx, args[1:], out)
	case "notices":
		return app.notices(ctx, args[1:], out)
	case "health":
		return app.health(ctx, args[1:], out)
	}
	rest := args[min(len(args), 2):]
	switch cmd {
	case "google client":
		return app.googleClient(ctx, rest, in, out)
	case "connector add":
		return app.connectorAdd(ctx, rest, in, out)
	case "connector list":
		return app.connectorList(ctx, out)
	case "connector verify":
		return app.connectorVerify(ctx, rest, out)
	case "connector remove":
		return app.connectorRemove(ctx, rest, out)
	case "subscription add":
		return app.subscriptionAdd(ctx, rest, out)
	case "subscription list":
		return app.subscriptionList(ctx, rest, out)
	case "subscription update":
		return app.subscriptionUpdate(ctx, rest, out)
	case "subscription check":
		return app.subscriptionCheck(ctx, out)
	case "subscription enable", "subscription disable", "subscription archive":
		return app.subscriptionSetStatus(ctx, args[1], rest, out)
	case "sink set":
		return app.sinkSet(ctx, rest, in, out)
	case "gmail labels":
		return app.gmailLabels(ctx, rest, out)
	case "gmail pubsub":
		return app.gmailPubSub(ctx, rest, in, out)
	case "sink list":
		return app.sinkList(ctx, out)
	case "sink remove":
		return app.sinkRemove(ctx, rest, out)
	}
	return fmt.Errorf("unknown command %q\n\n%s", strings.Join(args, " "), usage)
}

type app struct {
	cfg    config.Config
	db     *store.Store
	google *connector.Google
	log    *slog.Logger
	// gmailURL and pubsubURL are API endpoints; tests point them at fakes.
	gmailURL     string
	pubsubURL    string
	pubsubClient func(context.Context, pubsub.Config) (*pubsub.Client, error)
	now          func() time.Time
	// watches is set by pipeline, so that tests can wait for its registrations.
	watches *gmail.WatchKeeper
}

func open() (*app, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := store.Open(cfg.DatabaseURL, cfg.Box, log)
	if err != nil {
		return nil, err
	}
	db.OutageAfter = max(store.DefaultOutageAfter, 2*cfg.PollInterval)
	hc := &http.Client{Timeout: 60 * time.Second}
	return &app{cfg: cfg, db: db, google: &connector.Google{Store: db, HTTP: hc}, log: log,
		gmailURL: "https://gmail.googleapis.com", pubsubURL: "https://pubsub.googleapis.com"}, nil
}

func (a *app) gmailClient(account string) *gmail.Client {
	tokens := a.google.Tokens(account)
	return &gmail.Client{BaseURL: a.gmailURL, HTTP: a.google.HTTP,
		Token: tokens.Token, Invalidate: tokens.Invalidate, Retries: 3}
}

// sources are the kinds of system this build can watch, by subscription source name.
func (a *app) sources() map[string]source.Source {
	gm := &gmail.Source{Client: a.gmailClient, Store: a.db, ResyncSkew: a.cfg.ResyncSkew, MaxResyncPages: 10}
	return map[string]source.Source{gm.Name(): gm}
}

func filterKeys(sources map[string]source.Source) map[string]string {
	keys := map[string]string{}
	for name, s := range sources {
		keys[name] = s.FilterKey()
	}
	return keys
}

// pipeline wires the detector and a manager that is not running yet.
func (a *app) pipeline() (*watch.Manager, *detector.Detector) {
	sources := a.sources()
	d := &detector.Detector{
		Sources: sources,
		Store:   a.db,
		Sink:    huginn.FromStore(a.db, a.google.HTTP),
		PushActive: func(ctx context.Context, sub subscription.Subscription) (bool, error) {
			if sub.Source != "gmail" {
				return false, nil
			}
			return a.db.HasCredential(ctx, pubsub.CredentialName)
		},
		Log: a.log,
	}
	backoff := watch.Backoff{Base: a.cfg.BackoffBase, Max: a.cfg.BackoffMax}
	keeper := &gmail.WatchKeeper{
		Client:  a.gmailClient,
		Store:   a.db,
		Backoff: backoff.Delay,
		Now:     a.clock,
		Log:     a.log,
	}
	a.watches = keeper
	m := &watch.Manager{
		FilterKeys: filterKeys(sources),
		Check: func(ctx context.Context, sub subscription.Subscription) error {
			s := sources[sub.Source]
			if s.Connector() != connector.KindGoogle {
				return fmt.Errorf("no connector kind %s", s.Connector())
			}
			return a.google.Check(ctx, sub.Identity, sub.Account, s.Scopes())
		},
		Cause:   outageCause,
		Store:   a.db,
		Tick:    d.Tick,
		Poll:    a.cfg.PollInterval,
		Backoff: backoff,
		Log:     a.log,
	}
	runner := &pubsub.Runner{
		NewClient: a.pubsubClient,
		BaseURL:   a.pubsubURL,
		HTTP:      a.google.HTTP,
		OnHint:    func(email string) int { return m.HintAccount("gmail", email) },
		Backoff:   backoff.Delay,
		Log:       a.log,
	}
	m.OnReload = func(ctx context.Context, p watch.Plan) {
		var psCfg pubsub.Config
		err := a.db.Credential(ctx, pubsub.CredentialName, &psCfg)
		if errors.Is(err, store.ErrNotFound) {
			runner.Reconcile(ctx, nil)
			keeper.Stop()
			// A registration that was under way may have recorded its watch after the removal.
			if err := a.db.DeleteGmailWatches(ctx); err != nil {
				a.log.Error("cannot delete gmail watches", "error", err)
			}
			return
		}
		if err != nil {
			a.log.Error("cannot load gmail pubsub config; fallback polling continues", "error", err)
			return
		}
		runner.Reconcile(ctx, &psCfg)
		accounts := gmailWatchAccounts(p.Running())
		a.noticePushFailure(ctx, runner.Health(), accounts)
		keeper.Start(ctx, psCfg.Topic, accounts, p.PausedConnectorIDs())
	}
	m.OnStop = func() {
		runner.Stop()
		keeper.Stop()
	}
	return m, d
}

// outageCause tells the failures a person fixes differently apart.
func outageCause(err error) string {
	var he *gmail.HTTPError
	switch {
	case errors.Is(err, connector.ErrRevoked), oauth.IsRevoked(err), errors.As(err, &he) && he.Status == http.StatusUnauthorized:
		return store.CauseAccessRevoked
	case errors.Is(err, gmail.ErrHistoryExpired):
		return store.CauseCursorExpired
	}
	return ""
}

func serve(ctx context.Context) error {
	a, err := open()
	if err != nil {
		return err
	}
	defer a.db.Close()
	// Reloads only log a failed read, so a database that cannot be read has to stop serve here.
	if _, err := a.db.Subscriptions(ctx, "", subscription.StatusActive); err != nil {
		return err
	}
	m, _ := a.pipeline()
	a.log.Info("gna started")
	m.Run(ctx, a.cfg.ReloadInterval)
	return nil
}

func (a *app) googleClient(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("google client set", flag.ContinueOnError)
	id := fs.String("id", "", "OAuth client id")
	if len(args) == 0 || args[0] != "set" {
		return errors.New("usage: gna google client set --id ID")
	}
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	secretValue, err := readSecret(in, out, "Client secret: ")
	if err != nil {
		return err
	}
	if err := a.google.SetClient(ctx, oauth.Client{ID: *id, Secret: secretValue}); err != nil {
		return err
	}
	fmt.Fprintln(out, "Stored the Google OAuth client.")
	return nil
}

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(v string) error { *m = append(*m, v); return nil }

func (a *app) connectorAdd(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] != connector.KindGoogle {
		return errors.New("usage: gna connector add google --identity NAME --account EMAIL [--scope NAME]...")
	}
	fs := flag.NewFlagSet("connector add google", flag.ContinueOnError)
	identity := fs.String("identity", "", "the identity that owns this connector")
	account := fs.String("account", "", "the Google account to authorize")
	listen := fs.String("listen", "127.0.0.1:0", "address for the browser's redirect")
	var scopes multi
	fs.Var(&scopes, "scope", "scope to request, e.g. gmail.metadata (repeatable)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if err := subscription.ValidateIdentity(*identity); err != nil {
		return fmt.Errorf("--identity: %w", err)
	}
	if *account == "" {
		return errors.New("--account is required")
	}
	if len(scopes) == 0 {
		scopes = multi{"gmail.metadata"}
	}
	_, err := a.google.Add(ctx, *identity, *account, scopes, *listen, in, out)
	return err
}

func (a *app) connectorList(ctx context.Context, out io.Writer) error {
	cs, err := a.db.Connectors(ctx)
	if err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "CONNECTOR\tIDENTITY\tSTATUS\tVERIFIED\tSCOPES")
	for _, c := range cs {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", c.Ref(), c.Identity, c.Status, c.VerifiedAt.Format(time.RFC3339), shortScopes(c.Scopes))
	}
	return w.Flush()
}

func shortScopes(scopes []string) string {
	var out []string
	for _, s := range scopes {
		out = append(out, strings.TrimPrefix(s, "https://www.googleapis.com/auth/"))
	}
	return strings.Join(out, " ")
}

func (a *app) connectorVerify(ctx context.Context, ids []string, out io.Writer) error {
	if len(ids) == 0 {
		cs, err := a.db.Connectors(ctx)
		if err != nil {
			return err
		}
		for _, c := range cs {
			if c.Status != store.ConnectorRemoved {
				ids = append(ids, c.Ref())
			}
		}
	}
	var failed []error
	for _, id := range ids {
		if !strings.HasPrefix(id, connector.KindGoogle+":") {
			failed = append(failed, fmt.Errorf("%s: unknown connector kind", id))
			continue
		}
		if err := a.google.Verify(ctx, id); err != nil {
			fmt.Fprintf(out, "FAIL %s: %v\n", id, err)
			failed = append(failed, err)
		} else {
			fmt.Fprintf(out, "ok   %s\n", id)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("%d connector(s) failed verification", len(failed))
	}
	return nil
}

func (a *app) connectorRemove(ctx context.Context, refs []string, out io.Writer) error {
	if len(refs) != 1 {
		return errors.New("usage: gna connector remove REF")
	}
	deleted, err := a.db.RemoveConnector(ctx, refs[0])
	if err != nil {
		return err
	}
	if deleted {
		fmt.Fprintf(out, "Removed %s.", refs[0])
	} else {
		fmt.Fprintf(out, "Removed %s's token; its row stays because subscriptions or notices refer to it.", refs[0])
	}
	fmt.Fprintln(out, " Revoke Gná's access in the account too: https://myaccount.google.com/permissions")
	return nil
}

// sinkFlags parses --identity and --trigger, the pair a sink serves.
func sinkFlags(name string, args []string, extra func(*flag.FlagSet)) (identity, trigger string, err error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.StringVar(&identity, "identity", "", "identity whose events use the sink")
	fs.StringVar(&trigger, "trigger", "", "Huginn trigger name, as in the subscriptions")
	if extra != nil {
		extra(fs)
	}
	if err := fs.Parse(args); err != nil {
		return "", "", err
	}
	if err := subscription.ValidateIdentity(identity); err != nil {
		return "", "", fmt.Errorf("--identity: %w", err)
	}
	if err := subscription.ValidateSlug(trigger); err != nil {
		return "", "", fmt.Errorf("--trigger %w", err)
	}
	return identity, trigger, nil
}

func (a *app) sinkSet(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] != huginn.Kind {
		return errors.New("usage: gna sink set huginn --identity NAME --trigger NAME --url URL")
	}
	var base string
	identity, trigger, err := sinkFlags("sink set huginn", args[1:], func(fs *flag.FlagSet) {
		fs.StringVar(&base, "url", "", "Huginn base URL")
	})
	if err != nil {
		return err
	}
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		return errors.New("--url must be an http(s) URL")
	}
	token, err := readSecret(in, out, "Trigger token: ")
	if err != nil {
		return err
	}
	if err := a.db.PutSink(ctx, identity, trigger, huginn.Kind, base, token); err != nil {
		return err
	}
	fmt.Fprintf(out, "Events of identity %s for trigger %s now go to Huginn.\n", identity, trigger)
	return nil
}

func (a *app) sinkRemove(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != huginn.Kind {
		return errors.New("usage: gna sink remove huginn --identity NAME --trigger NAME")
	}
	identity, trigger, err := sinkFlags("sink remove huginn", args[1:], nil)
	if err != nil {
		return err
	}
	if err := a.db.RemoveSink(ctx, identity, trigger); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	fmt.Fprintf(out, "Back to Shadow mode for identity %s, trigger %s: events are recorded, not sent.\n", identity, trigger)
	return nil
}

func (a *app) sinkList(ctx context.Context, out io.Writer) error {
	sinks, err := a.db.Sinks(ctx)
	if err != nil {
		return err
	}
	if len(sinks) == 0 {
		fmt.Fprintln(out, "No sinks: every trigger is in Shadow mode.")
		return nil
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "IDENTITY\tTRIGGER\tKIND\tURL\tUPDATED")
	for _, k := range sinks {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", k.Identity, k.Trigger, k.Kind, k.BaseURL, k.UpdatedAt.Format(time.RFC3339))
	}
	return w.Flush()
}

// readSecret reads one line without echo on a terminal, or from piped input.
func readSecret(in io.Reader, out io.Writer, prompt string) (string, error) {
	var value string
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		fmt.Fprint(out, prompt)
		raw, err := term.ReadPassword(int(f.Fd()))
		fmt.Fprintln(out)
		if err != nil {
			return "", err
		}
		value = string(raw)
	} else {
		line, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && line == "" {
			return "", errors.New("no secret on stdin")
		}
		value = line
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return "", errors.New("the secret is empty")
	}
	return value, nil
}

func (a *app) gmailLabels(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("gmail labels", flag.ContinueOnError)
	account := fs.String("account", "", "the Google account whose labels to list")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *account == "" {
		return errors.New("usage: gna gmail labels --account EMAIL")
	}
	c, err := a.db.Connector(ctx, store.ConnectorRef(connector.KindGoogle, *account))
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("no Google connector for %s; run `gna connector add google` first", *account)
	}
	if err != nil {
		return err
	}
	if c.Status != store.ConnectorActive {
		return fmt.Errorf("connector %s is %s", c.Ref(), c.Status)
	}
	labels, err := a.gmailClient(c.Account).Labels(ctx)
	if err != nil {
		return err
	}
	slices.SortFunc(labels, func(x, y gmail.Label) int {
		return cmp.Or(cmp.Compare(x.Type, y.Type), cmp.Compare(x.Name, y.Name))
	})
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tNAME\tTYPE")
	for _, l := range labels {
		fmt.Fprintf(w, "%s\t%s\t%s\n", l.ID, l.Name, l.Type)
	}
	return w.Flush()
}

func (a *app) retryEvent(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("events retry", flag.ContinueOnError)
	identity := fs.String("identity", "", "owner of the event")
	id := fs.Int64("id", 0, "failed event id")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *identity == "" || *id <= 0 || fs.NArg() != 0 {
		return errors.New("usage: gna events retry --identity NAME --id ID")
	}
	if err := a.db.RetryEvent(ctx, *identity, *id); err != nil {
		return err
	}
	fmt.Fprintf(out, "Event %d is pending again.\n", *id)
	return nil
}
