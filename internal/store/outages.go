package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/progamesigner/gna/internal/subscription"
)

// DefaultOutageAfter is two of the default poll intervals: one missed poll and its
// retries are no outage, because the cursor catches up on them.
const DefaultOutageAfter = 10 * time.Minute

const (
	// CauseNoPoll means no poll finished and none failed: serve was stopped, its host
	// slept, or it hung.
	CauseNoPoll        = "no_poll"
	CauseAccessRevoked = "access_revoked"
	// CausePaused means the subscription could not run for another reason.
	CausePaused        = "paused"
	CauseCursorExpired = "cursor_expired"
	CauseReadFailed    = "read_failed"
	CauseDisabled      = "disabled"
	// CauseChanged means a new label or account took a fresh baseline.
	CauseChanged = "changed"
	// CauseClockBack means the last sync is dated in the future, so nobody can tell how
	// long ago it was.
	CauseClockBack = "clock_back"
)

// clockSlack is how far the clock may step back without casting doubt on the last sync.
const clockSlack = time.Minute

const (
	// RecoveredAll means the cursor replayed every change, only later than usual.
	RecoveredAll = "all"
	// RecoveredNewMail means mail that arrived since was found, but not other changes,
	// such as the label added to older mail.
	RecoveredNewMail = "new_mail"
	RecoveredNone    = "none"
)

// Outage is one stretch without a successful poll, from the last one before it to the
// first one after it.
type Outage struct {
	ID        int64
	StartedAt time.Time
	// EndedAt is zero while the outage lasts.
	EndedAt time.Time
	// Causes are in the order they were seen; the first began it.
	Causes []string
	// Detail is the latest error.
	Detail string
	// Recovered is what the sync that ended it caught up on; empty while it lasts.
	Recovered string
	// RecoveredItems counts newly recorded items in an expired-history scan, when measured.
	RecoveredItems *int
}

// Loss is why a sync could not continue from the old cursor, and what it recovered anyway.
type Loss struct {
	Cause, Recovered string
}

func (s *Store) outageAfter() time.Duration {
	if s.OutageAfter > 0 {
		return s.OutageAfter
	}
	return DefaultOutageAfter
}

// ClockWentBack says whether now is so far before synced, a time already past, that the
// time since then is unknown.
func ClockWentBack(synced, now time.Time) bool { return synced.Sub(now) > clockSlack }

// Overdue says whether a subscription last synced at synced is in an outage at now. When
// the time since then is unknown it is: a doubt must not look like coverage.
func Overdue(synced, now time.Time, after time.Duration) bool {
	return now.Sub(synced) > after || ClockWentBack(synced, now)
}

// Overdue is the function Overdue with this store's threshold.
func (s *Store) Overdue(synced, now time.Time) bool { return Overdue(synced, now, s.outageAfter()) }

// unnoticed starts the outage that nothing has recorded since the sync at synced.
func unnoticed(synced, now time.Time) *Outage {
	if ClockWentBack(synced, now) {
		return &Outage{StartedAt: now, Causes: []string{CauseClockBack}}
	}
	return &Outage{StartedAt: synced}
}

// lockSubscription makes everything that opens or ends a subscription's outages take turns.
func (s *Store) lockSubscription(ctx context.Context, tx *sql.Tx, id int64) error {
	if !s.postgres {
		return nil // SQLite already holds the write lock
	}
	_, err := s.exec(ctx, tx, `SELECT 1 FROM subscription WHERE id = ? FOR NO KEY UPDATE`, id)
	return err
}

// Health is what one subscription's coverage is worked out from.
type Health struct {
	SubscriptionRecord
	// Cursor is nil before the first sync and while the subscription is disabled.
	Cursor *Cursor
	// Outages are those that had not ended before the period, oldest first.
	Outages []Outage
	// Catchups are fallback-poll catch-up rows recorded since from, oldest first.
	Catchups []ReconcileCatchup
}

// Health reads the unarchived subscriptions, of one identity unless it is empty, with
// their cursors and the outages since from. It is one snapshot: a poll that finishes
// meanwhile shows in all of it or in none.
func (s *Store) Health(ctx context.Context, identity string, from time.Time) ([]Health, error) {
	opts := &sql.TxOptions{ReadOnly: true}
	if s.postgres {
		opts.Isolation = sql.LevelRepeatableRead // a SQLite read transaction already is a snapshot
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	records, err := s.subscriptions(ctx, tx, `(CAST(? AS TEXT) = '' OR s.identity = ?) AND s.status <> 'archived'
		ORDER BY s.identity, s.slug, s.id`, identity, identity)
	if err != nil {
		return nil, err
	}
	var out []Health
	for _, r := range records {
		h := Health{SubscriptionRecord: r}
		if h.Cursor, err = s.cursor(ctx, tx, r.ID); err != nil {
			return nil, err
		}
		if h.Outages, err = s.outages(ctx, tx, `subscription_id = ? AND (ended_at IS NULL OR ended_at >= ?)`, r.ID, s.ts(from)); err != nil {
			return nil, err
		}
		if h.Catchups, err = s.catchups(ctx, tx, `subscription_id = ? AND recorded_at >= ?`, r.ID, s.ts(from)); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, nil
}

// Outages returns the subscription's outages that touch the time from from to to, oldest first.
func (s *Store) Outages(ctx context.Context, subscriptionID int64, from, to time.Time) ([]Outage, error) {
	return s.outages(ctx, s.db, `subscription_id = ? AND started_at <= ? AND (ended_at IS NULL OR ended_at >= ?)`,
		subscriptionID, s.ts(to), s.ts(from))
}

func (s *Store) outages(ctx context.Context, db querier, where string, args ...any) ([]Outage, error) {
	rows, err := db.QueryContext(ctx, s.q(`SELECT id, started_at, ended_at, causes, detail, COALESCE(recovered, ''), recovered_items
		FROM sync_outage WHERE `+where+` ORDER BY started_at, id`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Outage
	for rows.Next() {
		var o Outage
		var started, ended stamp
		var causes jsonText
		if err := rows.Scan(&o.ID, &started, &ended, &causes, &o.Detail, &o.Recovered, &o.RecoveredItems); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(causes, &o.Causes); err != nil {
			return nil, err
		}
		o.StartedAt, o.EndedAt = started.Time, ended.Time
		out = append(out, o)
	}
	return out, rows.Err()
}

func (s *Store) openOutage(ctx context.Context, tx *sql.Tx, subscriptionID int64) (*Outage, error) {
	open, err := s.outages(ctx, tx, `subscription_id = ? AND ended_at IS NULL`, subscriptionID)
	if err != nil || len(open) == 0 {
		return nil, err
	}
	return &open[0], nil
}

// saveOutage inserts o, or updates it when it has an id. No outage starts after now: when
// the clock went back, one that seems to is dated now, where people look for it.
func (s *Store) saveOutage(ctx context.Context, tx *sql.Tx, subscriptionID int64, o Outage, now time.Time) error {
	causes, _ := json.Marshal(o.Causes)
	if o.StartedAt.After(now) {
		o.StartedAt = now
	}
	o.Detail = strings.ReplaceAll(strings.ToValidUTF8(o.Detail, "\ufffd"), "\x00", "") // PostgreSQL refuses these
	if detail := []rune(o.Detail); len(detail) > 500 {
		o.Detail = string(detail[:500])
	}
	args := []any{string(causes), o.Detail, s.nullTS(o.EndedAt), nullText(o.Recovered), o.RecoveredItems, s.ts(now), s.ts(o.StartedAt)}
	if o.ID != 0 {
		_, err := s.exec(ctx, tx, `UPDATE sync_outage SET causes = ?, detail = ?, ended_at = ?, recovered = ?, recovered_items = ?, updated_at = ?, started_at = ? WHERE id = ?`,
			append(args, o.ID)...)
		return err
	}
	_, err := s.exec(ctx, tx, `INSERT INTO sync_outage (causes, detail, ended_at, recovered, recovered_items, updated_at, started_at, created_at, subscription_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`, append(args, s.ts(now), subscriptionID)...)
	return err
}

func (o *Outage) addCause(cause string) {
	if !slices.Contains(o.Causes, cause) {
		o.Causes = append(o.Causes, cause)
	}
}

// Stall records that an active subscription has no successful poll at now, because of
// cause. It opens an outage once the last success is too long ago, and adds a new cause
// or error to one already open. CauseNoPoll only opens one: it says nothing new later.
func (s *Store) Stall(ctx context.Context, subscriptionID int64, cause, detail string, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.lockSubscription(ctx, tx, subscriptionID); err != nil {
		return err
	}
	var status string
	var last, changed stamp
	if err := tx.QueryRowContext(ctx, s.q(`SELECT s.status, s.updated_at, c.synced_at FROM subscription s
		LEFT JOIN subscription_cursor c ON c.subscription_id = s.id WHERE s.id = ?`), subscriptionID,
	).Scan(&status, &changed, &last); err != nil {
		return err
	}
	if status != subscription.StatusActive {
		return nil // it stopped after the caller read it
	}
	open, err := s.openOutage(ctx, tx, subscriptionID)
	if err != nil {
		return err
	}
	if open == nil {
		if last.IsZero() {
			last = changed // it never synced since it was set up
		}
		if !s.Overdue(last.Time, now) {
			return nil
		}
		open = unnoticed(last.Time, now)
	} else if !open.StartedAt.After(now) && (cause == CauseNoPoll || slices.Contains(open.Causes, cause) && open.Detail == detail) {
		return nil
	}
	if cause != CauseNoPoll || len(open.Causes) == 0 {
		open.addCause(cause)
		open.Detail = detail
	}
	if err := s.saveOutage(ctx, tx, subscriptionID, *open, now); err != nil {
		return err
	}
	return tx.Commit()
}

// endOutage ends the open outage, or records the gap since prev that nothing noticed. A
// gap below the threshold counts only when changes in it can be lost, and then it counts
// even if the clock did not move.
func (s *Store) endOutage(ctx context.Context, tx *sql.Tx, sub subscription.Subscription, prev *Cursor, at time.Time, losses []Loss, items int) error {
	if prev != nil && !prev.Matches(sub) {
		losses = append(losses, Loss{CauseChanged, RecoveredNone})
	}
	o, err := s.openOutage(ctx, tx, sub.ID)
	if err != nil {
		return err
	}
	if o == nil && prev != nil && (len(losses) > 0 || s.Overdue(prev.SyncedAt, at)) {
		o = unnoticed(prev.SyncedAt, at)
		if len(o.Causes) == 0 && s.Overdue(prev.SyncedAt, at) {
			o.addCause(CauseNoPoll)
		}
	}
	if o != nil {
		o.EndedAt, o.Recovered = at, RecoveredAll
		if prev == nil {
			o.Recovered = RecoveredNone // a baseline looks at nothing that came before
		}
		for _, l := range losses {
			o.addCause(l.Cause)
			if l.Cause == CauseCursorExpired {
				o.RecoveredItems = &items
			}
			if o.Recovered != RecoveredNone {
				o.Recovered = l.Recovered
			}
		}
		if err := s.saveOutage(ctx, tx, sub.ID, *o, at); err != nil {
			return err
		}
	}
	_, err = s.exec(ctx, tx, `UPDATE subscription SET tracked_since = ? WHERE id = ? AND (tracked_since IS NULL OR tracked_since > ?)`,
		s.ts(at), sub.ID, s.ts(at))
	return err
}

// stopWatching keeps an outage open for a subscription that is being disabled, from its
// last sync on, and ends the open one of a subscription that is being archived.
func (s *Store) stopWatching(ctx context.Context, tx *sql.Tx, id int64, status string, now time.Time) error {
	o, err := s.openOutage(ctx, tx, id)
	if err != nil {
		return err
	}
	if status == subscription.StatusArchived {
		if o == nil {
			return nil
		}
		o.EndedAt, o.Recovered = now, RecoveredNone
		return s.saveOutage(ctx, tx, id, *o, now)
	}
	if o == nil {
		cursor, err := s.cursor(ctx, tx, id)
		if err != nil || cursor == nil {
			return err
		}
		o = &Outage{StartedAt: cursor.SyncedAt}
	}
	o.addCause(CauseDisabled)
	return s.saveOutage(ctx, tx, id, *o, now)
}
