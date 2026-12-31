package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
)

const (
	WatchOK       = "ok"
	WatchExpiring = "expiring"
	WatchExpired  = "expired"
	WatchFailed   = "failed"
)

// GmailWatch records the Gmail Pub/Sub watch state of one Google connector.
type GmailWatch struct {
	ConnectorID       int64
	Identity          string
	Account           string
	Topic             string
	LabelIDs          []string
	HistoryID         string
	ExpiresAt         time.Time
	RenewedAt         time.Time
	LastError         string
	WarnedAt          time.Time
	ExpiredNotifiedAt time.Time
}

func (w GmailWatch) Ref() string { return ConnectorRef("google", w.Account) }

// State classifies the watch at now using warnBefore as the pre-expiry warning window.
func (w GmailWatch) State(now time.Time, warnBefore time.Duration) string {
	switch {
	case w.ExpiresAt.IsZero():
		return WatchFailed
	case !w.ExpiresAt.After(now):
		return WatchExpired
	case !w.ExpiresAt.After(now.Add(warnBefore)):
		return WatchExpiring
	default:
		return WatchOK
	}
}

func selectGmailWatches() pg.SelectStatement {
	w, c := table.GmailWatch, table.Connector
	return pg.SELECT(w.ConnectorID, c.Identity, c.Account, w.Topic, w.LabelIds, w.HistoryID,
		w.ExpiresAt, w.RenewedAt, w.LastError, w.WarnedAt, w.ExpiredNotifiedAt).
		FROM(w.INNER_JOIN(c, c.ID.EQ(w.ConnectorID)))
}

func scanGmailWatch(r row) (GmailWatch, error) {
	var w GmailWatch
	var labels []byte
	var expires, renewed, warned, expiredNotified sql.NullTime
	if err := r.Scan(&w.ConnectorID, &w.Identity, &w.Account, &w.Topic, &labels, &w.HistoryID,
		&expires, &renewed, &w.LastError, &warned, &expiredNotified); err != nil {
		return w, err
	}
	w.ExpiresAt, w.RenewedAt, w.WarnedAt, w.ExpiredNotifiedAt = expires.Time, renewed.Time, warned.Time, expiredNotified.Time
	err := json.Unmarshal(labels, &w.LabelIDs)
	return w, err
}

// GmailWatch returns the stored watch state for connectorID, or nil when none exists.
func (s *Store) GmailWatch(ctx context.Context, connectorID int64) (*GmailWatch, error) {
	w, err := scanGmailWatch(queryRow(ctx, s.db, selectGmailWatches().WHERE(table.GmailWatch.ConnectorID.EQ(pg.Int64(connectorID)))))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &w, nil
}

// GmailWatches returns Gmail watch records, filtered by identity unless it is empty.
func (s *Store) GmailWatches(ctx context.Context, identity string) ([]GmailWatch, error) {
	c := table.Connector
	stmt := selectGmailWatches().ORDER_BY(c.Identity, c.Account)
	if identity != "" {
		stmt = stmt.WHERE(c.Identity.EQ(pg.String(identity)))
	}
	return query(ctx, s.db, scanGmailWatch, stmt)
}

// SaveGmailWatch records a successful users.watch registration or renewal. If the
// connector's previous watch had already expired without a watch_expired notice, it
// records that notice in the same transaction before replacing the expiration.
func (s *Store) SaveGmailWatch(ctx context.Context, connectorID int64, topic string, labelIDs []string, historyID string, expiresAt, now time.Time, clearNotices bool) error {
	labelsJSON, _ := json.Marshal(labelIDs)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	w := table.GmailWatch
	var expires, warned, notified sql.NullTime
	var lastError string
	err = queryRow(ctx, tx, w.SELECT(w.ExpiresAt, w.LastError, w.WarnedAt, w.ExpiredNotifiedAt).
		WHERE(w.ConnectorID.EQ(pg.Int64(connectorID))).FOR(pg.UPDATE())).Scan(&expires, &lastError, &warned, &notified)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var expiredNotice *Notice
	if expires.Valid && !expires.Time.After(now) && !notified.Valid {
		detail := fmt.Sprintf("Gmail watch expired at %s before renewal; fallback polling continued", expires.Time.UTC().Format(time.RFC3339))
		if lastError != "" {
			detail += " (last error: " + lastError + ")"
		}
		expiredNotice = &Notice{Kind: NoticeWatchExpired, ConnectorID: connectorID, Detail: detail}
		if err := s.insertNotice(ctx, tx, *expiredNotice, now); err != nil {
			return err
		}
		if !expiresAt.After(now) { // the new expiration is past too, and this notice covers it
			notified = sql.NullTime{Time: now, Valid: true}
			if !warned.Valid {
				warned = notified
			}
		}
	}
	if clearNotices {
		warned, notified = sql.NullTime{}, sql.NullTime{}
	}
	if _, err := exec(ctx, tx, w.INSERT(w.ConnectorID, w.Topic, w.LabelIds, w.HistoryID, w.ExpiresAt, w.RenewedAt,
		w.WarnedAt, w.ExpiredNotifiedAt, w.CreatedAt, w.UpdatedAt).
		VALUES(connectorID, topic, string(labelsJSON), historyID, expiresAt, now, warned, notified, now, now).
		ON_CONFLICT(w.ConnectorID).DO_UPDATE(pg.SET(
		w.Topic.SET(w.EXCLUDED.Topic), w.LabelIds.SET(w.EXCLUDED.LabelIds), w.HistoryID.SET(w.EXCLUDED.HistoryID),
		w.ExpiresAt.SET(w.EXCLUDED.ExpiresAt), w.RenewedAt.SET(w.EXCLUDED.RenewedAt),
		w.LastError.SET(pg.String("")), w.LastErrorAt.SET(pg.TimestampzExp(pg.NULL)),
		w.WarnedAt.SET(w.EXCLUDED.WarnedAt), w.ExpiredNotifiedAt.SET(w.EXCLUDED.ExpiredNotifiedAt),
		w.UpdatedAt.SET(w.EXCLUDED.UpdatedAt)))); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if expiredNotice != nil {
		s.logNotice(*expiredNotice)
	}
	return nil
}

// RecordGmailWatchError stores the latest watch registration or renewal failure. A watch
// for the same topic and labels keeps its expiration and notification markers. One for
// other settings is forgotten, because it does not deliver what they ask for.
func (s *Store) RecordGmailWatchError(ctx context.Context, connectorID int64, topic string, labelIDs []string, errMsg string, now time.Time) error {
	labelsJSON, _ := json.Marshal(labelIDs)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	w := table.GmailWatch
	labels := pg.StringExp(pg.CAST(pg.String(string(labelsJSON))).AS("jsonb"))
	if _, err := exec(ctx, tx, w.UPDATE(w.Topic, w.LabelIds, w.HistoryID, w.ExpiresAt, w.RenewedAt, w.WarnedAt, w.ExpiredNotifiedAt).
		SET(topic, string(labelsJSON), "", nil, nil, nil, nil).
		WHERE(w.ConnectorID.EQ(pg.Int64(connectorID)).AND(w.Topic.NOT_EQ(pg.String(topic)).OR(w.LabelIds.NOT_EQ(labels))))); err != nil {
		return err
	}
	if _, err := exec(ctx, tx, w.INSERT(w.ConnectorID, w.Topic, w.LabelIds, w.LastError, w.LastErrorAt, w.CreatedAt, w.UpdatedAt).
		VALUES(connectorID, topic, string(labelsJSON), clean(errMsg, 500), now, now, now).
		ON_CONFLICT(w.ConnectorID).DO_UPDATE(pg.SET(w.LastError.SET(w.EXCLUDED.LastError),
		w.LastErrorAt.SET(w.EXCLUDED.LastErrorAt), w.UpdatedAt.SET(w.EXCLUDED.UpdatedAt)))); err != nil {
		return err
	}
	return tx.Commit()
}

// NotifyGmailWatch marks the watch's alert column and inserts the matching notice in one
// transaction, only if the watch still has expectedExpiresAt and has not yet been notified
// for that stage. A push_failed notice ignores the expiration. It returns true when a
// notice was recorded.
func (s *Store) NotifyGmailWatch(ctx context.Context, connectorID int64, expectedExpiresAt time.Time, kind, detail string, at time.Time) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	w := table.GmailWatch
	var set pg.UpdateStatement
	where := w.ConnectorID.EQ(pg.Int64(connectorID))
	warned := pg.COALESCE(w.WarnedAt, pg.TimestampzT(at))
	switch kind {
	case NoticeWatchExpiring:
		if expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_expiring requires non-zero expected expiration")
		}
		set = w.UPDATE(w.WarnedAt, w.UpdatedAt).SET(at, at)
		where = where.AND(w.ExpiresAt.EQ(pg.TimestampzT(expectedExpiresAt))).AND(w.WarnedAt.IS_NULL()).AND(w.ExpiredNotifiedAt.IS_NULL())
	case NoticeWatchExpired:
		if expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_expired requires non-zero expected expiration")
		}
		set = w.UPDATE(w.ExpiredNotifiedAt, w.WarnedAt, w.UpdatedAt).SET(at, warned, at)
		where = where.AND(w.ExpiresAt.EQ(pg.TimestampzT(expectedExpiresAt))).AND(w.ExpiredNotifiedAt.IS_NULL())
	case NoticeWatchFailed:
		if !expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_failed requires zero expected expiration")
		}
		set = w.UPDATE(w.ExpiredNotifiedAt, w.WarnedAt, w.UpdatedAt).SET(at, warned, at)
		where = where.AND(w.ExpiresAt.IS_NULL()).AND(w.ExpiredNotifiedAt.IS_NULL())
	case NoticePushFailed:
		set = w.UPDATE(w.PushFailedAt, w.UpdatedAt).SET(at, at)
		where = where.AND(w.PushFailedAt.IS_NULL())
	default:
		return false, fmt.Errorf("store: unsupported watch notice kind %q", kind)
	}
	updated, err := exec(ctx, tx, set.WHERE(where))
	if err != nil {
		return false, err
	}
	if updated == 0 {
		return false, nil
	}
	n := Notice{Kind: kind, ConnectorID: connectorID, Detail: detail}
	if err := s.insertNotice(ctx, tx, n, at); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.logNotice(n)
	return true, nil
}

// ClearPushFailed lets the next push failure leave a notice again, for accounts whose
// last such notice is from before a pull worked.
func (s *Store) ClearPushFailed(ctx context.Context, workedAt time.Time) error {
	w := table.GmailWatch
	_, err := exec(ctx, s.db, w.UPDATE(w.PushFailedAt, w.UpdatedAt).SET(nil, time.Now()).WHERE(w.PushFailedAt.LT(pg.TimestampzT(workedAt))))
	return err
}

// DeleteGmailWatch removes the stored watch row for connectorID.
func (s *Store) DeleteGmailWatch(ctx context.Context, connectorID int64) error {
	w := table.GmailWatch
	_, err := exec(ctx, s.db, w.DELETE().WHERE(w.ConnectorID.EQ(pg.Int64(connectorID))))
	return err
}

// DeleteGmailWatches removes every stored watch.
func (s *Store) DeleteGmailWatches(ctx context.Context) error {
	_, err := exec(ctx, s.db, table.GmailWatch.DELETE().WHERE(pg.Bool(true)))
	return err
}

// Fallback counts the new items that fallback polls of a subscription caught from from to to.
func (s *Store) Fallback(ctx context.Context, subscriptionID int64, from, to time.Time) (int, error) {
	return fallback(ctx, s.db, subscriptionID, from, to)
}

func fallback(ctx context.Context, db querier, subscriptionID int64, from, to time.Time) (n int, err error) {
	r := table.ReconcileCatchup
	err = queryRow(ctx, db, r.SELECT(pg.COALESCE(pg.SUMi(r.Items), pg.Int(0))).
		WHERE(r.SubscriptionID.EQ(pg.Int64(subscriptionID)).
			AND(r.RecordedAt.BETWEEN(pg.TimestampzT(from), pg.TimestampzT(to))))).Scan(&n)
	return n, err
}
