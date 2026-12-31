package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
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

const gmailWatchColumns = `w.connector_id, c.identity, c.account, w.topic, w.label_ids, w.history_id,
	w.expires_at, w.renewed_at, w.last_error, w.warned_at, w.expired_notified_at`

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
	w, err := scanGmailWatch(s.db.QueryRowContext(ctx, `
		SELECT `+gmailWatchColumns+`
		FROM gmail_watch w JOIN connector c ON c.id = w.connector_id
		WHERE w.connector_id = $1`, connectorID))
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
	return query(ctx, s.db, scanGmailWatch, `
		SELECT `+gmailWatchColumns+`
		FROM gmail_watch w JOIN connector c ON c.id = w.connector_id
		WHERE $1 = '' OR c.identity = $1
		ORDER BY c.identity, c.account`, identity)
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

	var expires, warned, notified sql.NullTime
	var lastError string
	err = tx.QueryRowContext(ctx, `SELECT expires_at, last_error, warned_at, expired_notified_at
		FROM gmail_watch WHERE connector_id = $1 FOR UPDATE`, connectorID).Scan(&expires, &lastError, &warned, &notified)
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
	if _, err := exec(ctx, tx, `
		INSERT INTO gmail_watch (connector_id, topic, label_ids, history_id, expires_at, renewed_at,
			warned_at, expired_notified_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $6, $6)
		ON CONFLICT (connector_id) DO UPDATE SET
			topic = excluded.topic, label_ids = excluded.label_ids, history_id = excluded.history_id,
			expires_at = excluded.expires_at, renewed_at = excluded.renewed_at, last_error = '', last_error_at = NULL,
			warned_at = excluded.warned_at, expired_notified_at = excluded.expired_notified_at,
			updated_at = excluded.updated_at`,
		connectorID, topic, string(labelsJSON), historyID, expiresAt, now, warned, notified); err != nil {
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
	if _, err := exec(ctx, tx, `
		UPDATE gmail_watch SET topic = $1, label_ids = $2, history_id = '', expires_at = NULL, renewed_at = NULL,
			warned_at = NULL, expired_notified_at = NULL
		WHERE connector_id = $3 AND (topic <> $1 OR label_ids <> $2)`,
		topic, string(labelsJSON), connectorID); err != nil {
		return err
	}
	if _, err := exec(ctx, tx, `
		INSERT INTO gmail_watch (connector_id, topic, label_ids, history_id, expires_at, renewed_at,
			last_error, last_error_at, created_at, updated_at)
		VALUES ($1, $2, $3, '', NULL, NULL, $4, $5, $5, $5)
		ON CONFLICT (connector_id) DO UPDATE SET
			last_error = excluded.last_error, last_error_at = excluded.last_error_at, updated_at = excluded.updated_at`,
		connectorID, topic, string(labelsJSON), clean(errMsg, 500), now); err != nil {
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

	var updated int64
	switch kind {
	case NoticeWatchExpiring:
		if expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_expiring requires non-zero expected expiration")
		}
		updated, err = exec(ctx, tx, `
			UPDATE gmail_watch SET warned_at = $1, updated_at = $1
			WHERE connector_id = $2 AND expires_at = $3 AND warned_at IS NULL AND expired_notified_at IS NULL`,
			at, connectorID, expectedExpiresAt)
	case NoticeWatchExpired:
		if expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_expired requires non-zero expected expiration")
		}
		updated, err = exec(ctx, tx, `
			UPDATE gmail_watch SET expired_notified_at = $1, warned_at = COALESCE(warned_at, $1), updated_at = $1
			WHERE connector_id = $2 AND expires_at = $3 AND expired_notified_at IS NULL`,
			at, connectorID, expectedExpiresAt)
	case NoticeWatchFailed:
		if !expectedExpiresAt.IsZero() {
			return false, errors.New("store: watch_failed requires zero expected expiration")
		}
		updated, err = exec(ctx, tx, `
			UPDATE gmail_watch SET expired_notified_at = $1, warned_at = COALESCE(warned_at, $1), updated_at = $1
			WHERE connector_id = $2 AND expires_at IS NULL AND expired_notified_at IS NULL`,
			at, connectorID)
	case NoticePushFailed:
		updated, err = exec(ctx, tx, `
			UPDATE gmail_watch SET push_failed_at = $1, updated_at = $1 WHERE connector_id = $2 AND push_failed_at IS NULL`,
			at, connectorID)
	default:
		return false, fmt.Errorf("store: unsupported watch notice kind %q", kind)
	}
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
	_, err := exec(ctx, s.db, `UPDATE gmail_watch SET push_failed_at = NULL, updated_at = $1 WHERE push_failed_at < $2`,
		time.Now(), workedAt)
	return err
}

// DeleteGmailWatch removes the stored watch row for connectorID.
func (s *Store) DeleteGmailWatch(ctx context.Context, connectorID int64) error {
	_, err := exec(ctx, s.db, `DELETE FROM gmail_watch WHERE connector_id = $1`, connectorID)
	return err
}

// DeleteGmailWatches removes every stored watch.
func (s *Store) DeleteGmailWatches(ctx context.Context) error {
	_, err := exec(ctx, s.db, `DELETE FROM gmail_watch`)
	return err
}

// Fallback counts the new items that fallback polls of a subscription caught from from to to.
func (s *Store) Fallback(ctx context.Context, subscriptionID int64, from, to time.Time) (int, error) {
	return fallback(ctx, s.db, subscriptionID, from, to)
}

func fallback(ctx context.Context, db querier, subscriptionID int64, from, to time.Time) (n int, err error) {
	err = db.QueryRowContext(ctx, `SELECT COALESCE(sum(items), 0) FROM reconcile_catchup
		WHERE subscription_id = $1 AND recorded_at BETWEEN $2 AND $3`, subscriptionID, from, to).Scan(&n)
	return n, err
}
