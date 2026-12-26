package gmail

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/progamesigner/gna/internal/store"
)

// WatchAccount is one Google connector that has active runnable Gmail subscriptions.
type WatchAccount struct {
	ConnectorID int64
	Identity    string
	Account     string
	LabelIDs    []string
}

// WatchKeeper registers, renews and monitors Gmail Pub/Sub watches per Google connector.
// Renewal errors never stop fallback polling; warnings and expiry notices fire once per
// incident and clear when a renewal extends the watch past the warning window.
type WatchKeeper struct {
	Client      func(account string) *Client
	Store       *store.Store
	RenewBefore time.Duration
	WarnBefore  time.Duration
	RetryAfter  time.Duration
	Now         func() time.Time
	Log         *slog.Logger
	// PauseRenewal skips users.watch calls while still checking expiry (used in tests).
	PauseRenewal bool

	mu        sync.Mutex
	nextRetry map[int64]time.Time
}

func (k *WatchKeeper) now() time.Time {
	if k.Now != nil {
		return k.Now().UTC()
	}
	return time.Now().UTC()
}

func (k *WatchKeeper) canRetry(connectorID int64, now time.Time) bool {
	if k.RetryAfter <= 0 {
		return true
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	until, ok := k.nextRetry[connectorID]
	return !ok || !now.Before(until)
}

func (k *WatchKeeper) deferRetry(connectorID int64, now time.Time) {
	if k.RetryAfter <= 0 {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.nextRetry == nil {
		k.nextRetry = map[int64]time.Time{}
	}
	k.nextRetry[connectorID] = now.Add(k.RetryAfter)
}

func (k *WatchKeeper) clearRetry(connectorID int64) {
	k.mu.Lock()
	delete(k.nextRetry, connectorID)
	k.mu.Unlock()
}

// Sync reconciles Gmail watches for active accounts against topic, records any expiry
// warnings or failures once per incident, and drops stale watch rows for connectors that
// have no active (running or paused) Gmail subscriptions.
func (k *WatchKeeper) Sync(ctx context.Context, topic string, active []WatchAccount, pausedConnectors map[int64]bool) {
	if topic == "" {
		return
	}
	now := k.now()
	activeSet := make(map[int64]bool, len(active))
	for _, a := range active {
		activeSet[a.ConnectorID] = true
		k.syncOne(ctx, topic, a, now)
	}
	existing, err := k.Store.GmailWatches(ctx, "")
	if err != nil {
		k.Log.Error("cannot read gmail watches", "error", err)
		return
	}
	for _, w := range existing {
		if !activeSet[w.ConnectorID] && !pausedConnectors[w.ConnectorID] {
			if err := k.Store.DeleteGmailWatch(ctx, w.ConnectorID); err != nil {
				k.Log.Warn("cannot delete stale gmail watch", "connector", w.Ref(), "error", err)
			}
			k.clearRetry(w.ConnectorID)
		}
	}
}

func (k *WatchKeeper) syncOne(ctx context.Context, topic string, a WatchAccount, now time.Time) {
	labels := sortedUnique(a.LabelIDs)
	ref := store.ConnectorRef("google", a.Account)
	w, err := k.Store.GmailWatch(ctx, a.ConnectorID)
	if err != nil {
		k.Log.Error("cannot read gmail watch", "connector", ref, "error", err)
		return
	}
	needsRenew := w == nil ||
		w.ExpiresAt.IsZero() ||
		w.Topic != topic ||
		!slices.Equal(w.LabelIDs, labels) ||
		!w.ExpiresAt.After(now.Add(k.RenewBefore))

	if needsRenew && !k.PauseRenewal && k.canRetry(a.ConnectorID, now) {
		res, err := k.Client(a.Account).Watch(ctx, topic, labels)
		if err != nil {
			k.deferRetry(a.ConnectorID, now)
			k.Log.Warn("gmail watch renewal failed", "connector", ref, "error", err)
			if saveErr := k.Store.RecordGmailWatchError(ctx, a.ConnectorID, topic, labels, err.Error(), now); saveErr != nil {
				k.Log.Error("cannot record gmail watch error", "connector", ref, "error", saveErr)
			}
		} else {
			k.clearRetry(a.ConnectorID)
			clearNotices := res.Expiration.After(now.Add(k.WarnBefore))
			if saveErr := k.Store.SaveGmailWatch(ctx, a.ConnectorID, topic, labels, res.HistoryID, res.Expiration, now, clearNotices); saveErr != nil {
				k.Log.Error("cannot save gmail watch", "connector", ref, "error", saveErr)
			} else {
				k.Log.Info("gmail watch renewed", "connector", ref, "expires_at", res.Expiration.UTC().Format(time.RFC3339),
					"history_id", res.HistoryID, "labels", len(labels))
			}
		}
		w, err = k.Store.GmailWatch(ctx, a.ConnectorID)
		if err != nil {
			k.Log.Error("cannot reload gmail watch", "connector", ref, "error", err)
			return
		}
	}
	if w == nil {
		return
	}
	k.checkExpiry(ctx, w, now)
}

func (k *WatchKeeper) checkExpiry(ctx context.Context, w *store.GmailWatch, now time.Time) {
	switch w.State(now, k.WarnBefore) {
	case store.WatchFailed:
		if !w.ExpiredNotifiedAt.IsZero() {
			return
		}
		detail := "Gmail watch registration failed; fallback polling continues"
		if w.LastError != "" {
			detail += ": " + w.LastError
		}
		if err := k.Store.Notice(ctx, store.Notice{Kind: store.NoticeWatchFailed, ConnectorID: w.ConnectorID, Detail: detail}); err != nil {
			k.Log.Error("cannot record watch_failed notice", "connector", w.Ref(), "error", err)
			return
		}
		if err := k.Store.MarkGmailWatchExpiredNotified(ctx, w.ConnectorID, now); err != nil {
			k.Log.Error("cannot mark watch_failed notified", "connector", w.Ref(), "error", err)
		}
	case store.WatchExpired:
		if !w.ExpiredNotifiedAt.IsZero() {
			return
		}
		detail := fmt.Sprintf("Gmail watch expired at %s; fallback polling continues", w.ExpiresAt.UTC().Format(time.RFC3339))
		if w.LastError != "" {
			detail += " (last error: " + w.LastError + ")"
		}
		if err := k.Store.Notice(ctx, store.Notice{Kind: store.NoticeWatchExpired, ConnectorID: w.ConnectorID, Detail: detail}); err != nil {
			k.Log.Error("cannot record watch_expired notice", "connector", w.Ref(), "error", err)
			return
		}
		if err := k.Store.MarkGmailWatchExpiredNotified(ctx, w.ConnectorID, now); err != nil {
			k.Log.Error("cannot mark watch_expired notified", "connector", w.Ref(), "error", err)
		}
	case store.WatchExpiring:
		if !w.WarnedAt.IsZero() {
			return
		}
		left := w.ExpiresAt.Sub(now).Round(time.Second)
		detail := fmt.Sprintf("Gmail watch expires at %s (in %s); renewal has not extended it", w.ExpiresAt.UTC().Format(time.RFC3339), left)
		if w.LastError != "" {
			detail += " (last error: " + w.LastError + ")"
		}
		if err := k.Store.Notice(ctx, store.Notice{Kind: store.NoticeWatchExpiring, ConnectorID: w.ConnectorID, Detail: detail}); err != nil {
			k.Log.Error("cannot record watch_expiring notice", "connector", w.Ref(), "error", err)
			return
		}
		if err := k.Store.MarkGmailWatchWarned(ctx, w.ConnectorID, now); err != nil {
			k.Log.Error("cannot mark watch_expiring notified", "connector", w.Ref(), "error", err)
		}
	}
}

func sortedUnique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}
