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
)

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

// Overdue says whether a subscription last synced at synced is in an outage at now.
func (s *Store) Overdue(synced, now time.Time) bool { return now.Sub(synced) > s.outageAfter() }

// lockSubscription makes everything that opens or ends a subscription's outages take turns.
func (s *Store) lockSubscription(ctx context.Context, tx *sql.Tx, id int64) error {
	if !s.postgres {
		return nil // SQLite already holds the write lock
	}
	_, err := s.exec(ctx, tx, `SELECT 1 FROM subscription WHERE id = ? FOR NO KEY UPDATE`, id)
	return err
}

// Outages returns the subscription's outages that touch the time from from to to, oldest first.
func (s *Store) Outages(ctx context.Context, subscriptionID int64, from, to time.Time) ([]Outage, error) {
	return s.outages(ctx, s.db, `subscription_id = ? AND started_at < ? AND (ended_at IS NULL OR ended_at > ?)`,
		subscriptionID, s.ts(to), s.ts(from))
}

func (s *Store) outages(ctx context.Context, db querier, where string, args ...any) ([]Outage, error) {
	rows, err := db.QueryContext(ctx, s.q(`SELECT id, started_at, ended_at, causes, detail, COALESCE(recovered, '')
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
		if err := rows.Scan(&o.ID, &started, &ended, &causes, &o.Detail, &o.Recovered); err != nil {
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

// saveOutage inserts o, or updates it when it has an id.
func (s *Store) saveOutage(ctx context.Context, tx *sql.Tx, subscriptionID int64, o Outage, now time.Time) error {
	causes, _ := json.Marshal(o.Causes)
	if !o.EndedAt.IsZero() && o.EndedAt.Before(o.StartedAt) {
		o.EndedAt = o.StartedAt // the clock stepped back
	}
	o.Detail = strings.ReplaceAll(strings.ToValidUTF8(o.Detail, "\ufffd"), "\x00", "") // PostgreSQL refuses these
	if detail := []rune(o.Detail); len(detail) > 500 {
		o.Detail = string(detail[:500])
	}
	args := []any{string(causes), o.Detail, s.nullTS(o.EndedAt), nullText(o.Recovered), s.ts(now)}
	if o.ID != 0 {
		_, err := s.exec(ctx, tx, `UPDATE sync_outage SET causes = ?, detail = ?, ended_at = ?, recovered = ?, updated_at = ? WHERE id = ?`,
			append(args, o.ID)...)
		return err
	}
	_, err := s.exec(ctx, tx, `INSERT INTO sync_outage (causes, detail, ended_at, recovered, updated_at, created_at, subscription_id, started_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, append(args, s.ts(now), subscriptionID, s.ts(o.StartedAt))...)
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
		open = &Outage{StartedAt: last.Time}
	} else if cause == CauseNoPoll || slices.Contains(open.Causes, cause) && open.Detail == detail {
		return nil
	}
	open.addCause(cause)
	open.Detail = detail
	if err := s.saveOutage(ctx, tx, subscriptionID, *open, now); err != nil {
		return err
	}
	return tx.Commit()
}

// endOutage ends the open outage, or records the gap since prev that nothing noticed. A
// gap below the threshold counts only when changes in it can be lost.
func (s *Store) endOutage(ctx context.Context, tx *sql.Tx, sub subscription.Subscription, prev *Cursor, at time.Time, losses []Loss) error {
	if prev != nil && !prev.Matches(sub) {
		losses = append(losses, Loss{CauseChanged, RecoveredNone})
	}
	o, err := s.openOutage(ctx, tx, sub.ID)
	if err != nil {
		return err
	}
	if o == nil && prev != nil && at.After(prev.SyncedAt) {
		if s.Overdue(prev.SyncedAt, at) {
			o = &Outage{StartedAt: prev.SyncedAt, Causes: []string{CauseNoPoll}}
		} else if len(losses) > 0 {
			o = &Outage{StartedAt: prev.SyncedAt}
		}
	}
	if o != nil {
		o.EndedAt, o.Recovered = at, RecoveredAll
		if prev == nil {
			o.Recovered = RecoveredNone // a baseline looks at nothing that came before
		}
		for _, l := range losses {
			o.addCause(l.Cause)
			if o.Recovered != RecoveredNone {
				o.Recovered = l.Recovered
			}
		}
		if err := s.saveOutage(ctx, tx, sub.ID, *o, at); err != nil {
			return err
		}
	}
	_, err = s.exec(ctx, tx, `UPDATE subscription SET tracked_since = ? WHERE id = ? AND tracked_since IS NULL`, s.ts(at), sub.ID)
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
