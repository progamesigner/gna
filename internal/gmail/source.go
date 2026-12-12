package gmail

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// ScopeMetadata reads ids, labels and headers but no bodies, and rejects `q` searches,
// so subscriptions filter by label.
const ScopeMetadata = "https://www.googleapis.com/auth/gmail.metadata"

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

func (s *Source) Observe(ctx context.Context, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	c := s.Client(sub.Account)
	if cursor == nil {
		// Remember where the mailbox is now; report nothing that already exists.
		version, err := c.Profile(ctx)
		return source.Result{Baseline: true, Version: version}, err
	}
	records, version, err := c.History(ctx, cursor.Version, sub.Filter)
	if errors.Is(err, ErrHistoryExpired) {
		return s.resync(ctx, c, sub, cursor)
	}
	if err != nil {
		return source.Result{}, err
	}
	if version == "" {
		version = cursor.Version
	}
	return source.Result{Version: version, Changes: changes(records, sub.Filter)}, nil
}

func changes(records []History, label string) []store.Change {
	var out []store.Change
	for _, r := range records {
		for _, a := range r.MessagesAdded {
			if slices.Contains(a.Message.LabelIDs, label) {
				out = append(out, store.Change{Item: a.Message.ID, Object: a.Message.ThreadID})
			}
		}
		for _, a := range r.LabelsAdded {
			if slices.Contains(a.LabelIDs, label) {
				out = append(out, store.Change{Item: a.Message.ID, Object: a.Message.ThreadID})
			}
		}
	}
	return out
}

// The cursor fell out of Gmail's history window. Take a fresh historyId first, then
// list the label newest first and keep unreported messages that arrived after the last
// good sync minus the skew. Older mail is never reported.
func (s *Source) resync(ctx context.Context, c *Client, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	if err := s.Store.Notice(ctx, sub.Identity, "cursor_expired", sub.ID,
		fmt.Sprintf("history %s expired; resyncing", cursor.Version)); err != nil {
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
			reported, err := s.Store.Reported(ctx, sub.Identity, sub.ID, m.ID)
			if err != nil {
				return source.Result{}, err
			}
			if reported {
				continue
			}
			meta, err := c.Message(ctx, m.ID)
			if err != nil {
				return source.Result{}, err
			}
			date, err := strconv.ParseInt(meta.InternalDate, 10, 64)
			if err != nil {
				return source.Result{}, fmt.Errorf("message %s: bad internalDate %q", m.ID, meta.InternalDate)
			}
			if date < since {
				break scan
			}
			found = append(found, store.Change{Item: m.ID, Object: meta.ThreadID})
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
