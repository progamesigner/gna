package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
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
	LastErrorAt       time.Time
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

// ReconcileCatchup records newly discovered items caught by a periodic fallback poll.
type ReconcileCatchup struct {
	Items      int
	RecordedAt time.Time
}

const gmailWatchColumns = `w.connector_id, c.identity, c.account, w.topic, w.label_ids, w.history_id,
	w.expires_at, w.renewed_at, w.last_error, w.last_error_at, w.warned_at, w.expired_notified_at`

func scanGmailWatch(row interface{ Scan(...any) error }) (GmailWatch, error) {
	var w GmailWatch
	var labels []byte
	var expires, renewed, lastErr, warned, expiredNotified sql.NullTime
	if err := row.Scan(&w.ConnectorID, &w.Identity, &w.Account, &w.Topic, &labels, &w.HistoryID,
		&expires, &renewed, &w.LastError, &lastErr, &warned, &expiredNotified); err != nil {
		return w, err
	}
	if err := json.Unmarshal(labels, &w.LabelIDs); err != nil {
		return w, err
	}
	w.ExpiresAt = expires.Time
	w.RenewedAt = renewed.Time
	w.LastErrorAt = lastErr.Time
	w.WarnedAt = warned.Time
	w.ExpiredNotifiedAt = expiredNotified.Time
	return w, nil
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
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+gmailWatchColumns+`
		FROM gmail_watch w JOIN connector c ON c.id = w.connector_id
		WHERE $1 = '' OR c.identity = $1
		ORDER BY c.identity, c.account`, identity)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GmailWatch
	for rows.Next() {
		w, err := scanGmailWatch(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// SaveGmailWatch records a successful users.watch registration or renewal. If the
// connector's previous watch had already expired without a watch_expired notice, it
// records that notice in the same transaction before replacing the expiration.
func (s *Store) SaveGmailWatch(ctx context.Context, connectorID int64, topic string, labelIDs []string, historyID string, expiresAt, now time.Time, clearNotices bool) error {
	if labelIDs == nil {
		labelIDs = []string{}
	}
	labelsJSON, _ := json.Marshal(labelIDs)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	query := `SELECT expires_at, last_error, expired_notified_at FROM gmail_watch WHERE connector_id = $1 FOR UPDATE`
	var prevExpires, prevExpiredNotified sql.NullTime
	var prevLastError string
	var expiredNotice *Notice
	err = tx.QueryRowContext(ctx, query, connectorID).Scan(&prevExpires, &prevLastError, &prevExpiredNotified)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && prevExpires.Valid && !prevExpires.Time.After(now) && !prevExpiredNotified.Valid {
		detail := fmt.Sprintf("Gmail watch expired at %s before renewal; fallback polling continued", prevExpires.Time.UTC().Format(time.RFC3339))
		if prevLastError != "" {
			detail += " (last error: " + prevLastError + ")"
		}
		expiredNotice = &Notice{Kind: NoticeWatchExpired, ConnectorID: connectorID, Detail: detail}
		if err := s.insertNotice(ctx, tx, *expiredNotice, now); err != nil {
			return err
		}
	}

	switch {
	case clearNotices:
		_, err = exec(ctx, tx, `
			INSERT INTO gmail_watch (connector_id, topic, label_ids, history_id, expires_at, renewed_at,
				last_error, last_error_at, warned_at, expired_notified_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, '', NULL, NULL, NULL, $6, $6)
			ON CONFLICT (connector_id) DO UPDATE SET
				topic = excluded.topic, label_ids = excluded.label_ids, history_id = excluded.history_id,
				expires_at = excluded.expires_at, renewed_at = excluded.renewed_at,
				last_error = '', last_error_at = NULL, warned_at = NULL, expired_notified_at = NULL,
				updated_at = excluded.updated_at`,
			connectorID, topic, string(labelsJSON), historyID, expiresAt, now)
	case expiredNotice != nil && !expiresAt.After(now):
		// Keep the newly recorded watch_expired marker when the returned expiration is already past.
		_, err = exec(ctx, tx, `
			INSERT INTO gmail_watch (connector_id, topic, label_ids, history_id, expires_at, renewed_at,
				last_error, last_error_at, warned_at, expired_notified_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, '', NULL, $6, $6, $6, $6)
			ON CONFLICT (connector_id) DO UPDATE SET
				topic = excluded.topic, label_ids = excluded.label_ids, history_id = excluded.history_id,
				expires_at = excluded.expires_at, renewed_at = excluded.renewed_at,
				last_error = '', last_error_at = NULL,
				warned_at = COALESCE(gmail_watch.warned_at, excluded.warned_at),
				expired_notified_at = COALESCE(gmail_watch.expired_notified_at, excluded.expired_notified_at),
				updated_at = excluded.updated_at`,
			connectorID, topic, string(labelsJSON), historyID, expiresAt, now)
	default:
		_, err = exec(ctx, tx, `
			INSERT INTO gmail_watch (connector_id, topic, label_ids, history_id, expires_at, renewed_at,
				last_error, last_error_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, '', NULL, $6, $6)
			ON CONFLICT (connector_id) DO UPDATE SET
				topic = excluded.topic, label_ids = excluded.label_ids, history_id = excluded.history_id,
				expires_at = excluded.expires_at, renewed_at = excluded.renewed_at,
				last_error = '', last_error_at = NULL, updated_at = excluded.updated_at`,
			connectorID, topic, string(labelsJSON), historyID, expiresAt, now)
	}
	if err != nil {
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
	if labelIDs == nil {
		labelIDs = []string{}
	}
	labelsJSON, _ := json.Marshal(labelIDs)
	msg := cleanError(errMsg)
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
		connectorID, topic, string(labelsJSON), msg, now); err != nil {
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

// Catchups returns fallback-poll catch-up rows for subscriptionID in [from, to], oldest first.
func (s *Store) Catchups(ctx context.Context, subscriptionID int64, from, to time.Time) ([]ReconcileCatchup, error) {
	return s.catchups(ctx, s.db, `subscription_id = $1 AND recorded_at >= $2 AND recorded_at <= $3`,
		subscriptionID, from, to)
}

func (s *Store) catchups(ctx context.Context, db querier, where string, args ...any) ([]ReconcileCatchup, error) {
	rows, err := db.QueryContext(ctx, `SELECT items, recorded_at FROM reconcile_catchup WHERE `+where+` ORDER BY recorded_at, id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ReconcileCatchup
	for rows.Next() {
		var c ReconcileCatchup
		if err := rows.Scan(&c.Items, &c.RecordedAt); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// cleanText drops what PostgreSQL refuses to store.
func cleanText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\ufffd"), "\x00", "")
}

func cleanError(s string) string {
	s = cleanText(s)
	if r := []rune(s); len(r) > 500 {
		s = string(r[:500])
	}
	return s
}
