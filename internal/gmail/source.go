package gmail

import (
	"context"
	"errors"
	"fmt"
	"net/url"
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

func (s *Source) Observe(ctx context.Context, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	c := s.Client(sub.Account)
	if cursor == nil {
		// Remember where the mailbox is now; report nothing that already exists.
		version, err := c.Profile(ctx)
		return source.Result{Baseline: true, Version: version}, err
	}
	records, version, err := c.History(ctx, cursor.Position, sub.Filter)
	if errors.Is(err, ErrHistoryExpired) {
		res, err := s.resync(ctx, c, sub, cursor)
		if err != nil {
			err = fmt.Errorf("%w; resync: %w", ErrHistoryExpired, err)
		}
		return res, err
	}
	if err != nil {
		return source.Result{}, err
	}
	found, err := s.describe(ctx, c, sub, cursor, changes(records, sub.Filter))
	return source.Result{Version: version, Changes: found}, err
}

// After this many messages that Gmail failed to answer for, a late poll stops asking.
const maxUnanswered = 3

// describe adds the details of the messages not reported yet. A message Gmail refuses is
// reported without them. When Gmail fails to answer, the poll fails and is tried again,
// but only until it is overdue: then the message is reported without its details.
func (s *Source) describe(ctx context.Context, c *Client, sub subscription.Subscription, cursor *store.Cursor, found []store.Change) ([]store.Change, error) {
	seen, err := s.Store.Reported(ctx, sub.ID, found)
	if err != nil {
		return nil, err
	}
	unanswered := 0
	for i := range found {
		id := found[i].Item
		if seen[id] {
			continue // only an item's first change counts
		}
		seen[id] = true
		if unanswered >= maxUnanswered {
			continue
		}
		m, err := c.Message(ctx, id)
		switch {
		case err == nil:
			found[i].Details = details(m)
		case refused(err):
		case s.late(ctx, cursor, err):
			unanswered++
		default:
			return nil, err
		}
	}
	return found, nil
}

// late says whether Gmail failed to answer for a message for too long to keep waiting.
func (s *Source) late(ctx context.Context, cursor *store.Cursor, err error) bool {
	return ctx.Err() == nil && transient(err) && s.Store.Overdue(cursor.SyncedAt, time.Now())
}

// transient says whether Gmail may answer the same request later.
func transient(err error) bool {
	var he *HTTPError
	var transport *url.Error
	if errors.As(err, &he) {
		return he.Status == 403 && he.rateLimited() || he.Status == 408 || he.Status == 429 || he.Status >= 500
	}
	return errors.As(err, &transport)
}

// refused says whether Gmail will never answer for this message, though the access is good.
func refused(err error) bool {
	var he *HTTPError
	return errors.Is(err, ErrNotFound) ||
		errors.As(err, &he) && he.Status >= 400 && he.Status != 401 && he.Status != 403 && !transient(err)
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
// good sync minus the skew. A message that cannot be read is reported without its details,
// like in describe, but failing reads fail the resync when none succeeds or too many fail.
func (s *Source) resync(ctx context.Context, c *Client, sub subscription.Subscription, cursor *store.Cursor) (source.Result, error) {
	notices := []store.Notice{{Kind: store.NoticeCursorExpired, SubscriptionID: sub.ID,
		Detail: fmt.Sprintf("history %s expired; resynced", cursor.Position)}}
	version, err := c.Profile(ctx)
	if err != nil {
		return source.Result{}, err
	}
	now := time.Now()
	since := cursor.SyncedAt
	if since.After(now) {
		since = now // the clock went back; a date in the future would skip new mail
	}
	oldest := since.Add(-s.ResyncSkew).UnixMilli()
	var found []store.Change
	token, complete := "", false
	read, unanswered := false, 0
	var failure error
scan:
	for range max(s.MaxResyncPages, 1) {
		msgs, next, err := c.Messages(ctx, sub.Filter, token)
		if err != nil {
			return source.Result{}, err
		}
		page := make([]store.Change, len(msgs))
		for i, m := range msgs {
			page[i].Item = m.Id
		}
		reported, err := s.Store.Reported(ctx, sub.ID, page)
		if err != nil {
			return source.Result{}, err
		}
		for _, m := range msgs {
			if reported[m.Id] {
				continue
			}
			meta, err := c.Message(ctx, m.Id)
			if err != nil {
				if !refused(err) {
					if unanswered++; unanswered > maxUnanswered || !s.late(ctx, cursor, err) {
						return source.Result{}, err
					}
					failure = err
				}
				found = append(found, store.Change{Item: m.Id, Object: m.ThreadId})
				continue
			}
			read = true
			if meta.InternalDate == 0 {
				return source.Result{}, fmt.Errorf("message %s: missing internalDate", m.Id)
			}
			if meta.InternalDate < oldest {
				complete = true
				break scan
			}
			found = append(found, store.Change{Item: m.Id, Object: meta.ThreadId, Details: details(meta)})
		}
		if next == "" {
			complete = true
			break
		}
		token = next
	}
	if failure != nil && !read {
		return source.Result{}, failure
	}
	loss := store.Loss{Cause: store.CauseCursorExpired, Recovered: store.RecoveredNewMail}
	if store.ClockWentBack(cursor.SyncedAt, now) {
		loss.Recovered = store.RecoveredNone // mail from before now can be new too
	}
	if !complete {
		loss.Recovered = store.RecoveredNone
		notices = append(notices, store.Notice{Kind: store.NoticeCursorExpired, SubscriptionID: sub.ID,
			Detail: fmt.Sprintf("resync stopped after %d pages; older mail may be missing", s.MaxResyncPages)})
	}
	// Pages arrive newest first; report oldest first, as history does.
	slices.Reverse(found)
	return source.Result{Version: version, Changes: found, Notices: notices, Losses: []store.Loss{loss}}, nil
}
