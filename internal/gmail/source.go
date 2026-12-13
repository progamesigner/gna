package gmail

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	api "google.golang.org/api/gmail/v1"

	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// ScopeMetadata reads ids, labels and headers but no bodies, and rejects `q` searches,
// so subscriptions filter by label.
const ScopeMetadata = api.GmailMetadataScope

// Source watches one label of one Gmail account through users.history.list, with the
// historyId as the version. Items are messages; objects are threads.
type Source struct {
	// Client returns the API client for an account.
	Client func(account string) *Client
	Store  *store.Store
	// How far before the last good sync a resync still reports mail.
	ResyncSkew     time.Duration
	MaxResyncPages int
}

var _ source.Source = (*Source)(nil)

func (*Source) Name() string      { return "gmail" }
func (*Source) FilterKey() string { return "label" }
func (*Source) Connector() string { return "google" }
func (*Source) Scopes() []string  { return []string{ScopeMetadata} }

// Discover lists the account's labels; a label id is a subscription's filter.
func (s *Source) Discover(ctx context.Context, account string) ([]source.Option, error) {
	labels, err := s.Client(account).Labels(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]source.Option, 0, len(labels))
	for _, l := range labels {
		out = append(out, source.Option{Value: l.ID, Name: l.Name, Kind: l.Type})
	}
	return out, nil
}

func (s *Source) Observe(ctx context.Context, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	c := s.Client(sub.Account)
	if cursor == nil {
		// Remember where the mailbox is now; report nothing that already exists.
		version, err := c.Profile(ctx)
		return source.Result{Baseline: true, Version: version}, err
	}
	records, version, err := c.History(ctx, cursor.Position, sub.Filter)
	if errors.Is(err, ErrHistoryExpired) {
		return s.resync(ctx, c, sub, cursor)
	}
	if err != nil {
		return source.Result{}, err
	}
	if version == "" {
		version = cursor.Position
	}
	return source.Result{Version: version, Changes: changes(records, sub.Filter)}, nil
}

func changes(records []*api.History, label string) []store.Change {
	var out []store.Change
	for _, r := range records {
		for _, a := range r.MessagesAdded {
			if slices.Contains(a.Message.LabelIds, label) {
				out = append(out, store.Change{Item: a.Message.Id, Object: a.Message.ThreadId})
			}
		}
		for _, a := range r.LabelsAdded {
			if slices.Contains(a.LabelIds, label) {
				out = append(out, store.Change{Item: a.Message.Id, Object: a.Message.ThreadId})
			}
		}
	}
	return out
}

// The cursor fell out of Gmail's history window. Take a fresh historyId first, then
// list the label newest first and keep unreported messages that arrived after the last
// good sync minus the skew. Older mail is never reported.
func (s *Source) resync(ctx context.Context, c *Client, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	if err := s.Store.Notice(ctx, store.Notice{Kind: store.NoticeCursorExpired, SubscriptionID: sub.ID,
		Detail: fmt.Sprintf("history %s expired; resyncing", cursor.Position)}); err != nil {
		return source.Result{}, err
	}
	version, err := c.Profile(ctx)
	if err != nil {
		return source.Result{}, err
	}
	since := cursor.SyncedAt.Add(-s.ResyncSkew).UnixMilli()
	var found []store.Change
	token := ""
scan:
	for range max(s.MaxResyncPages, 1) {
		msgs, next, err := c.Messages(ctx, sub.Filter, token)
		if err != nil {
			return source.Result{}, err
		}
		for _, m := range msgs {
			reported, err := s.Store.Reported(ctx, sub.ID, m.Id)
			if err != nil {
				return source.Result{}, err
			}
			if reported {
				continue
			}
			meta, err := c.Message(ctx, m.Id)
			if err != nil {
				return source.Result{}, err
			}
			if meta.InternalDate == 0 {
				return source.Result{}, fmt.Errorf("message %s: missing internalDate", m.Id)
			}
			if meta.InternalDate < since {
				break scan
			}
			found = append(found, store.Change{Item: m.Id, Object: meta.ThreadId})
		}
		if next == "" {
			break
		}
		token = next
	}
	// Pages arrive newest first; report oldest first, as history does.
	slices.Reverse(found)
	return source.Result{Version: version, Changes: found}, nil
}
