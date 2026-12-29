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

// A watch lasts up to 7 days. Gná renews it with this much left, and warns with this much left.
const (
	WatchRenewBefore = 48 * time.Hour
	WatchWarnBefore  = 24 * time.Hour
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
	Client func(account string) *Client
	Store  *store.Store
	// Backoff is the wait after so many failed registrations in a row; nil retries at once.
	Backoff func(failures int) time.Duration
	Now     func() time.Time
	Log     *slog.Logger
	// PauseRenewal skips users.watch calls while still checking expiry (used in tests).
	PauseRenewal bool

	mu      sync.Mutex
	retries map[int64]retry
	active  *syncRun
}

type retry struct {
	failures int
	at       time.Time
}

type syncRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (k *WatchKeeper) now() time.Time {
	if k.Now != nil {
		return k.Now().UTC()
	}
	return time.Now().UTC()
}

// Start runs Sync in the background, unless the last one is still running: Gmail can take
// minutes to refuse a registration, and the caller has subscriptions to look after.
func (k *WatchKeeper) Start(ctx context.Context, topic string, active []WatchAccount, pausedConnectors map[int64]bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.active != nil {
		select {
		case <-k.active.done:
		default:
			return
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	run := &syncRun{cancel: cancel, done: make(chan struct{})}
	k.active = run
	go func() {
		defer close(run.done)
		defer cancel()
		k.Sync(ctx, topic, active, pausedConnectors)
	}()
}

// Wait returns once the Sync that Start began is over.
func (k *WatchKeeper) Wait() {
	k.mu.Lock()
	run := k.active
	k.mu.Unlock()
	if run != nil {
		<-run.done
	}
}

// Stop cancels the Sync that Start began and waits for it.
func (k *WatchKeeper) Stop() {
	k.mu.Lock()
	run := k.active
	k.mu.Unlock()
	if run != nil {
		run.cancel()
		<-run.done
	}
}

func (k *WatchKeeper) canRetry(connectorID int64, now time.Time) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return !now.Before(k.retries[connectorID].at)
}

func (k *WatchKeeper) deferRetry(connectorID int64, now time.Time) {
	if k.Backoff == nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.retries == nil {
		k.retries = map[int64]retry{}
	}
	n := k.retries[connectorID].failures + 1
	k.retries[connectorID] = retry{failures: n, at: now.Add(k.Backoff(n))}
}

func (k *WatchKeeper) clearRetry(connectorID int64) {
	k.mu.Lock()
	delete(k.retries, connectorID)
	k.mu.Unlock()
}

// Sync reconciles Gmail watches for active accounts against topic, records any expiry
// warnings or failures once per incident, also for paused connectors, which it does not renew,
// and drops watch rows of connectors without active (running or paused) Gmail subscriptions.
func (k *WatchKeeper) Sync(ctx context.Context, topic string, active []WatchAccount, pausedConnectors map[int64]bool) {
	if topic == "" {
		return
	}
	now := k.now()
	activeSet := make(map[int64]bool, len(active))
	for _, a := range active {
		activeSet[a.ConnectorID] = true
		k.syncOne(ctx, topic, a, now)
		if ctx.Err() != nil {
			return
		}
	}
	existing, err := k.Store.GmailWatches(ctx, "")
	if err != nil {
		k.Log.Error("cannot read gmail watches", "error", err)
		return
	}
	for _, w := range existing {
		switch {
		case activeSet[w.ConnectorID]:
		case pausedConnectors[w.ConnectorID]:
			k.checkExpiry(ctx, &w, now)
		default:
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
		!w.ExpiresAt.After(now.Add(WatchRenewBefore))

	if needsRenew && !k.PauseRenewal && k.canRetry(a.ConnectorID, now) {
		res, err := k.Client(a.Account).Watch(ctx, topic, labels)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			k.deferRetry(a.ConnectorID, k.now()) // Gmail may have taken minutes to fail
			k.Log.Warn("gmail watch renewal failed", "connector", ref, "error", err)
			if saveErr := k.Store.RecordGmailWatchError(ctx, a.ConnectorID, topic, labels, err.Error(), now); saveErr != nil {
				k.Log.Error("cannot record gmail watch error", "connector", ref, "error", saveErr)
			}
		} else {
			k.clearRetry(a.ConnectorID)
			clearNotices := res.Expiration.After(now.Add(WatchWarnBefore))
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
	var kind, detail string
	switch w.State(now, WatchWarnBefore) {
	case store.WatchFailed:
		if !w.ExpiredNotifiedAt.IsZero() {
			return
		}
		kind = store.NoticeWatchFailed
		detail = "Gmail watch registration failed; fallback polling continues; check that the Pub/Sub " +
			"topic is in the same project as the Google OAuth client and that Gmail may publish to it"
		if w.LastError != "" {
			detail += ": " + w.LastError
		}
	case store.WatchExpired:
		if !w.ExpiredNotifiedAt.IsZero() {
			return
		}
		kind = store.NoticeWatchExpired
		detail = fmt.Sprintf("Gmail watch expired at %s; fallback polling continues", w.ExpiresAt.UTC().Format(time.RFC3339))
		if w.LastError != "" {
			detail += " (last error: " + w.LastError + ")"
		}
	case store.WatchExpiring:
		if !w.WarnedAt.IsZero() {
			return
		}
		kind = store.NoticeWatchExpiring
		left := w.ExpiresAt.Sub(now).Round(time.Second)
		detail = fmt.Sprintf("Gmail watch expires at %s (in %s); renewal has not extended it", w.ExpiresAt.UTC().Format(time.RFC3339), left)
		if w.LastError != "" {
			detail += " (last error: " + w.LastError + ")"
		}
	default:
		return
	}
	if _, err := k.Store.NotifyGmailWatch(ctx, w.ConnectorID, w.ExpiresAt, kind, detail, now); err != nil {
		k.Log.Error("cannot record watch notice", "kind", kind, "connector", w.Ref(), "error", err)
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
