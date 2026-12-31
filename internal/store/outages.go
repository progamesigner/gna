package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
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
	CreatedAt time.Time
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
func lockSubscription(ctx context.Context, tx *sql.Tx, id int64) error {
	s := table.Subscription
	_, err := exec(ctx, tx, s.SELECT(s.ID).WHERE(s.ID.EQ(pg.Int64(id))).FOR(pg.NO_KEY_UPDATE()))
	return err
}

// Health is what one subscription's coverage is worked out from.
type Health struct {
	SubscriptionRecord
	// Cursor is nil before the first sync and while the subscription is disabled.
	Cursor *Cursor
	// Outages are those that had not ended before the period, oldest first.
	Outages []Outage
	// Fallback counts the new items that fallback polls caught in the period.
	Fallback int
}

// Health reads the unarchived subscriptions, of one identity unless it is empty, with
// their cursors and what happened between from and to. It is one snapshot: a poll that finishes
// meanwhile shows in all of it or in none.
func (s *Store) Health(ctx context.Context, identity string, from, to time.Time) ([]Health, error) {
	opts := &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	records, err := subscriptions(ctx, tx, ofIdentity(identity).AND(notArchived()))
	if err != nil {
		return nil, err
	}
	o := table.SyncOutage
	var out []Health
	for _, r := range records {
		h := Health{SubscriptionRecord: r}
		if h.Cursor, err = s.cursor(ctx, tx, r.ID); err != nil {
			return nil, err
		}
		if h.Outages, err = outages(ctx, tx, r.ID, o.EndedAt.IS_NULL().OR(o.EndedAt.GT_EQ(pg.TimestampzT(from)))); err != nil {
			return nil, err
		}
		if h.Fallback, err = fallback(ctx, tx, r.ID, from, to); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, nil
}

// Outages returns the subscription's outages that touch the time from from to to, oldest first.
func (s *Store) Outages(ctx context.Context, subscriptionID int64, from, to time.Time) ([]Outage, error) {
	o := table.SyncOutage
	return outages(ctx, s.db, subscriptionID, o.StartedAt.LT_EQ(pg.TimestampzT(to)).
		AND(o.EndedAt.IS_NULL().OR(o.EndedAt.GT_EQ(pg.TimestampzT(from)))))
}

func outages(ctx context.Context, db querier, subscriptionID int64, where pg.BoolExpression) ([]Outage, error) {
	o := table.SyncOutage
	return query(ctx, db, scanOutage, o.SELECT(o.ID, o.StartedAt, o.CreatedAt, o.EndedAt, o.Causes, o.Detail,
		pg.COALESCE(o.Recovered, pg.String("")), o.RecoveredItems).
		WHERE(o.SubscriptionID.EQ(pg.Int64(subscriptionID)).AND(where)).ORDER_BY(o.StartedAt, o.ID))
}

func scanOutage(r row) (Outage, error) {
	var o Outage
	var ended sql.NullTime
	var causes []byte
	if err := r.Scan(&o.ID, &o.StartedAt, &o.CreatedAt, &ended, &causes, &o.Detail, &o.Recovered, &o.RecoveredItems); err != nil {
		return o, err
	}
	o.EndedAt = ended.Time
	err := json.Unmarshal(causes, &o.Causes)
	return o, err
}

func (s *Store) openOutage(ctx context.Context, tx *sql.Tx, subscriptionID int64) (*Outage, error) {
	open, err := outages(ctx, tx, subscriptionID, table.SyncOutage.EndedAt.IS_NULL())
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
	t := table.SyncOutage
	columns := pg.ColumnList{t.Causes, t.Detail, t.EndedAt, t.Recovered, t.RecoveredItems, t.UpdatedAt, t.StartedAt}
	values := []any{clean(o.Detail, 500), null(o.EndedAt), null(o.Recovered), o.RecoveredItems, now, o.StartedAt}
	if o.ID != 0 {
		_, err := exec(ctx, tx, t.UPDATE(columns).SET(string(causes), values...).WHERE(t.ID.EQ(pg.Int64(o.ID))))
		return err
	}
	_, err := exec(ctx, tx, t.INSERT(columns, t.CreatedAt, t.SubscriptionID).
		VALUES(string(causes), append(values, now, subscriptionID)...))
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
// With notify, an outage leaves one notice, but not right after downtime.
func (s *Store) Stall(ctx context.Context, subscriptionID int64, cause, detail string, notify bool, now time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := lockSubscription(ctx, tx, subscriptionID); err != nil {
		return err
	}
	sub, c := table.Subscription, table.SubscriptionCursor
	var status string
	var last time.Time
	if err := queryRow(ctx, tx, pg.SELECT(sub.Status, pg.COALESCE(c.SyncedAt, sub.UpdatedAt)).
		FROM(sub.LEFT_JOIN(c, c.SubscriptionID.EQ(sub.ID))).WHERE(sub.ID.EQ(pg.Int64(subscriptionID)))).
		Scan(&status, &last); err != nil {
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
		if !s.Overdue(last, now) {
			return nil
		}
		open = unnoticed(last, now)
	} else if notify = notify && s.Overdue(open.CreatedAt, now); !notify && !open.StartedAt.After(now) &&
		(cause == CauseNoPoll || slices.Contains(open.Causes, cause) && open.Detail == detail) {
		return nil
	}
	if cause != CauseNoPoll || len(open.Causes) == 0 {
		open.addCause(cause)
		open.Detail = detail
	}
	if err := s.saveOutage(ctx, tx, subscriptionID, *open, now); err != nil {
		return err
	}
	if !notify {
		return tx.Commit()
	}
	since := fmt.Sprintf("no successful poll since %s; ", open.StartedAt.UTC().Format(time.RFC3339)) // tells outages apart
	return s.commitNoticeOnce(ctx, tx, Notice{Kind: NoticeSubscriptionPaused, SubscriptionID: subscriptionID,
		Detail: since + "Gná keeps trying, see gna health: " + detail}, table.Notice.Detail.LIKE(pg.String(since+"%")), now)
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
	t := table.Subscription
	_, err = exec(ctx, tx, t.UPDATE(t.TrackedSince).SET(at).WHERE(t.ID.EQ(pg.Int64(sub.ID)).
		AND(t.TrackedSince.IS_NULL().OR(t.TrackedSince.GT(pg.TimestampzT(at))))))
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
