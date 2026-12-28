package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"golang.org/x/term"

	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

const maxCredentialsBytes = 64 * 1024

func (a *app) gmailPubSub(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: gna gmail pubsub set|show|remove ...")
	}
	switch args[0] {
	case "set":
		return a.gmailPubSubSet(ctx, args[1:], in, out)
	case "show":
		return a.gmailPubSubShow(ctx, args[1:], out)
	case "remove":
		return a.gmailPubSubRemove(ctx, args[1:], out)
	default:
		return fmt.Errorf("unknown gmail pubsub command %q (use set, show or remove)", args[0])
	}
}

func (a *app) gmailPubSubSet(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("gmail pubsub set", flag.ContinueOnError)
	topic := fs.String("topic", "", "Pub/Sub topic (projects/<project>/topics/<name>)")
	sub := fs.String("subscription", "", "Pub/Sub pull subscription (projects/<project>/subscriptions/<name>)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return errors.New("usage: gna gmail pubsub set --topic TOPIC --subscription SUBSCRIPTION")
	}
	if err := pubsub.ValidateTopic(*topic); err != nil {
		return fmt.Errorf("--%w", err)
	}
	if err := pubsub.ValidateSubscription(*sub); err != nil {
		return fmt.Errorf("--%w", err)
	}
	creds, err := readCredentials(in, out)
	if err != nil {
		return err
	}
	email, err := pubsub.ValidateCredentials(creds)
	if err != nil {
		return err
	}
	cfg := pubsub.Config{
		Topic:           *topic,
		Subscription:    *sub,
		CredentialsJSON: string(creds),
	}
	if err := a.db.SetCredential(ctx, pubsub.CredentialName, cfg); err != nil {
		return err
	}
	fmt.Fprintf(out, "Configured Gmail Pub/Sub push hints (topic %s, subscription %s, service account %s).\n",
		cfg.Topic, cfg.Subscription, email)
	return nil
}

func (a *app) gmailPubSubShow(ctx context.Context, args []string, out io.Writer) error {
	if len(args) > 0 {
		return errors.New("usage: gna gmail pubsub show")
	}
	var cfg pubsub.Config
	err := a.db.Credential(ctx, pubsub.CredentialName, &cfg)
	if errors.Is(err, store.ErrNotFound) {
		fmt.Fprintln(out, "No Gmail Pub/Sub configured: Gná runs in polling-only mode.")
		return nil
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Topic:           %s\n", cfg.Topic)
	fmt.Fprintf(out, "Subscription:    %s\n", cfg.Subscription)
	fmt.Fprintf(out, "Service account: %s\n", pubsub.ServiceAccountEmail(cfg))
	return nil
}

func (a *app) gmailPubSubRemove(ctx context.Context, args []string, out io.Writer) error {
	if len(args) > 0 {
		return errors.New("usage: gna gmail pubsub remove")
	}
	if err := a.db.DeleteCredential(ctx, pubsub.CredentialName); err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	watches, err := a.db.GmailWatches(ctx, "")
	if err != nil {
		return err
	}
	for _, w := range watches {
		if err := a.db.DeleteGmailWatch(ctx, w.ConnectorID); err != nil {
			return err
		}
	}
	fmt.Fprintln(out, "Removed Gmail Pub/Sub configuration: Gná will run in polling-only mode.")
	return nil
}

func readCredentials(in io.Reader, out io.Writer) ([]byte, error) {
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		fmt.Fprintln(out, "Paste the Google Cloud service account JSON key, then press Ctrl-D:")
	}
	raw, err := io.ReadAll(io.LimitReader(in, maxCredentialsBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxCredentialsBytes {
		return nil, fmt.Errorf("service account JSON exceeds %d bytes", maxCredentialsBytes)
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("no service account JSON on stdin")
	}
	return []byte(trimmed), nil
}

func (a *app) watchRenewBefore() time.Duration {
	if a.cfg.WatchRenewBefore > 0 {
		return a.cfg.WatchRenewBefore
	}
	return 48 * time.Hour
}

func (a *app) watchWarnBefore() time.Duration {
	if a.cfg.WatchWarnBefore > 0 {
		return a.cfg.WatchWarnBefore
	}
	return 24 * time.Hour
}

func (a *app) clock() time.Time {
	if a.now != nil {
		return a.now().UTC()
	}
	return time.Now().UTC()
}

// noticePushFailure leaves each account one notice once pulls have failed for as long as an
// outage takes, and allows the next one when a pull works again.
func (a *app) noticePushFailure(ctx context.Context, h pubsub.Health, accounts []gmail.WatchAccount) {
	if h.Working {
		if err := a.db.ClearPushFailed(ctx); err != nil {
			a.log.Error("cannot clear pubsub failure", "error", err)
		}
		return
	}
	if h.Err == nil || time.Since(h.FailingSince) < cmp.Or(a.db.OutageAfter, store.DefaultOutageAfter) {
		return
	}
	detail := fmt.Sprintf("Gmail Pub/Sub has failed since %s, so new mail waits for the next poll; "+
		"check the subscription and service account in `gna gmail pubsub show`: %s",
		h.FailingSince.UTC().Format(time.RFC3339), strings.Join(strings.Fields(h.Err.Error()), " "))
	for _, acct := range accounts {
		if _, err := a.db.NotifyGmailWatch(ctx, acct.ConnectorID, time.Time{}, store.NoticePushFailed, detail, a.clock()); err != nil {
			a.log.Error("cannot record pubsub notice", "connector_id", acct.ConnectorID, "error", err)
		}
	}
}

func gmailWatchAccounts(subs []subscription.Subscription) []gmail.WatchAccount {
	byConnector := map[int64]*gmail.WatchAccount{}
	for _, s := range subs {
		if s.Source != "gmail" {
			continue
		}
		acct, ok := byConnector[s.ConnectorID]
		if !ok {
			acct = &gmail.WatchAccount{
				ConnectorID: s.ConnectorID,
				Identity:    s.Identity,
				Account:     s.Account,
			}
			byConnector[s.ConnectorID] = acct
		}
		acct.LabelIDs = append(acct.LabelIDs, s.Filter)
	}
	out := make([]gmail.WatchAccount, 0, len(byConnector))
	for _, acct := range byConnector {
		out = append(out, *acct)
	}
	slices.SortFunc(out, func(a, b gmail.WatchAccount) int {
		return cmp.Or(cmp.Compare(a.Identity, b.Identity), cmp.Compare(a.Account, b.Account))
	})
	return out
}
