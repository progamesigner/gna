// Package store keeps Gná's state in SQLite or PostgreSQL: subscriptions, connectors,
// per-subscription cursors, reported items, the event outbox, notices, and encrypted
// credentials. Only Gná writes here. Queries use the SQL both databases accept,
// written with `?`; the schema is the same in both (migrations/postgres, migrations/sqlite).
package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/subscription"
	_ "modernc.org/sqlite"
)

var (
	// ErrNotFound means no row has that key.
	ErrNotFound = errors.New("store: not found")
	// ErrConflict means the row changed since it was read (its version moved on).
	ErrConflict = errors.New("store: changed since read; read it again")
	// ErrUnreadable means a read failed, so its answer is unknown.
	ErrUnreadable = errors.New("store: cannot read")
)

type Store struct {
	db       *sql.DB
	postgres bool
	box      *secret.Box
	log      *slog.Logger
	// OutageAfter is how long a subscription may go without a successful poll before that
	// is an outage; 0 means DefaultOutageAfter.
	OutageAfter time.Duration
}

// Open connects to dsn and brings its schema up to date. A dsn starting with postgres:// or
// postgresql:// is PostgreSQL; anything else is a SQLite path, optionally `sqlite:path`.
func Open(ctx context.Context, dsn string, box *secret.Box, log *slog.Logger) (*Store, error) {
	s := &Store{box: box, log: log}
	var err error
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		s.postgres = true
		s.db, err = sql.Open("pgx", dsn)
	} else {
		q := url.Values{}
		// busy_timeout first: switching to WAL needs a lock another process may hold.
		q.Add("_pragma", "busy_timeout(5000)")
		q.Add("_pragma", "journal_mode(WAL)")
		q.Add("_pragma", "foreign_keys(1)")
		// Take the write lock at BEGIN, so a transaction never fails upgrading from read to write.
		q.Add("_txlock", "immediate")
		s.db, err = sql.Open("sqlite", "file:"+strings.TrimPrefix(dsn, "sqlite:")+"?"+q.Encode())
	}
	if err != nil {
		return nil, err
	}
	if !s.postgres {
		// One connection serializes writers, which SQLite needs anyway.
		s.db.SetMaxOpenConns(1)
	}
	if err := s.migrate(ctx); err != nil {
		_ = s.db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

// q rewrites `?` placeholders as $1, $2, … for PostgreSQL. No query has `?` in a literal.
func (s *Store) q(query string) string {
	if !s.postgres {
		return query
	}
	var b strings.Builder
	n := 0
	for _, r := range query {
		if r == '?' {
			n++
			b.WriteString("$" + strconv.Itoa(n))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (s *Store) exec(ctx context.Context, db querier, query string, args ...any) (int64, error) {
	res, err := db.ExecContext(ctx, s.q(query), args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// sqliteTime is how SQLite columns hold a timestamptz: UTC text that sorts by time.
const sqliteTime = "2006-01-02T15:04:05.000Z"

// ts converts a time for a timestamptz column.
func (s *Store) ts(t time.Time) any {
	if s.postgres {
		return t.UTC()
	}
	return t.UTC().Format(sqliteTime)
}

// nullTS is ts, with NULL for the zero time.
func (s *Store) nullTS(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return s.ts(t)
}

// stamp scans a timestamptz column from either database; a NULL leaves it zero.
type stamp struct{ time.Time }

func (t *stamp) Scan(v any) error {
	switch v := v.(type) {
	case nil:
		t.Time = time.Time{}
	case time.Time:
		t.Time = v
	case string:
		return t.parse(v)
	case []byte:
		return t.parse(string(v))
	default:
		return fmt.Errorf("store: cannot scan %T as a time", v)
	}
	return nil
}

func (t *stamp) parse(v string) error {
	parsed, err := time.Parse(time.RFC3339Nano, v)
	t.Time = parsed
	return err
}

// jsonText scans a jsonb column from either database.
type jsonText []byte

// It is compacted, because PostgreSQL returns jsonb with spaces and SQLite as written.
func (j *jsonText) Scan(v any) error {
	var raw []byte
	switch v := v.(type) {
	case string:
		raw = []byte(v)
	case []byte:
		raw = v
	default:
		return fmt.Errorf("store: cannot scan %T as JSON", v)
	}
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		return err
	}
	*j = b.Bytes()
	return nil
}

// Cursor is the last position of a subscription's source that Gná processed.
type Cursor struct {
	SubscriptionID int64
	SpecHash       string
	Position       string
	SyncedAt       time.Time
}

// Matches says whether the cursor still belongs to sub; a changed spec or connector
// starts over from a fresh baseline.
func (c *Cursor) Matches(sub subscription.Subscription) bool {
	return c != nil && c.SubscriptionID == sub.ID && c.SpecHash == sub.SpecHash
}

// Cursor returns the subscription's cursor, or nil before its baseline.
func (s *Store) Cursor(ctx context.Context, subscriptionID int64) (*Cursor, error) {
	return s.cursor(ctx, s.db, subscriptionID)
}

func (s *Store) cursor(ctx context.Context, db querier, subscriptionID int64) (*Cursor, error) {
	c := Cursor{SubscriptionID: subscriptionID}
	var synced stamp
	err := db.QueryRowContext(ctx,
		s.q(`SELECT spec_hash, position, synced_at FROM subscription_cursor WHERE subscription_id = ?`), subscriptionID,
	).Scan(&c.SpecHash, &c.Position, &synced)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	c.SyncedAt = synced.Time
	return &c, err
}

// putCursor returns ErrConflict when sub is no longer active or changed since it was read,
// so a worker that has not been reloaded yet cannot bring a cleared cursor back. It also
// ends the outage this sync ends; losses are what kept the old cursor from catching up.
func (s *Store) putCursor(ctx context.Context, tx *sql.Tx, sub subscription.Subscription, position string, at time.Time, losses []Loss, items int) error {
	if err := s.lockSubscription(ctx, tx, sub.ID); err != nil {
		return err
	}
	prev, err := s.cursor(ctx, tx, sub.ID)
	if err != nil {
		return err
	}
	n, err := s.exec(ctx, tx, `
		INSERT INTO subscription_cursor (subscription_id, spec_hash, position, synced_at, created_at, updated_at)
		SELECT id, ?, ?, ?, ?, ? FROM subscription WHERE id = ? AND version = ? AND status = 'active'
		ON CONFLICT (subscription_id) DO UPDATE SET
			spec_hash = excluded.spec_hash, position = excluded.position,
			synced_at = excluded.synced_at, updated_at = excluded.updated_at`,
		sub.SpecHash, position, s.ts(at), s.ts(at), s.ts(at), sub.ID, sub.Version)
	if err == nil && n == 0 {
		err = ErrConflict
	}
	if err != nil {
		return err
	}
	return s.endOutage(ctx, tx, sub, prev, at, losses, items)
}

func (s *Store) PutCursor(ctx context.Context, sub subscription.Subscription, position string, at time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.putCursor(ctx, tx, sub, position, at, nil, 0); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) reported(ctx context.Context, db querier, subscriptionID int64, itemID string) (bool, error) {
	var n int
	err := db.QueryRowContext(ctx,
		s.q(`SELECT count(*) FROM reported_item WHERE subscription_id = ? AND item_id = ?`), subscriptionID, itemID,
	).Scan(&n)
	return n > 0, err
}

// Reported says whether an item (e.g. a Gmail message) was already part of an event.
func (s *Store) Reported(ctx context.Context, subscriptionID int64, itemID string) (bool, error) {
	return s.reported(ctx, s.db, subscriptionID, itemID)
}

// Change is one item that may be new, inside the object it belongs to (a message in a
// thread, an event in a calendar), in the order the source saw it.
type Change struct {
	Item   string
	Object string
	Details
}

// describesBetterThan ranks two changes of one object as the source of its event's
// details. It looks at the items only, because a source may see an old item last.
func (c Change) describesBetterThan(d Change) bool {
	if auto := c.AutoReply == AutoReplyYes; auto != (d.AutoReply == AutoReplyYes) {
		return !auto
	}
	if !c.ReceivedAt.Equal(d.ReceivedAt) {
		return c.ReceivedAt.After(d.ReceivedAt)
	}
	return c.Item > d.Item
}

// Details describe one item. Sender and Subject are untrusted text, for reading only:
// never use them to identify, deduplicate or authorize anything, and never log them.
type Details struct {
	Sender  string
	Subject string
	// AutoReply says whether the item is an automatic reply; empty means unknown.
	AutoReply string
	// ReceivedAt is when the source got the item; zero means unknown.
	ReceivedAt time.Time
}

const (
	AutoReplyYes     = "yes"
	AutoReplyNo      = "no"
	AutoReplyUnknown = "unknown"
)

// Event is what Gná reports: new items in one object, at one source position.
type Event struct {
	ID             int64
	SubscriptionID int64
	Identity       string
	// Subscription is the subscription's slug.
	Subscription      string
	Source            string
	Account           string
	Trigger           string
	ObjectID          string
	ItemIDs           []string
	Position          string
	IdempotencyKey    string
	Status            string
	Attempts          int
	PermanentFailures int
	NextAttemptAt     time.Time
	LastError         string
	CreatedAt         time.Time
	// Details are those of the item received last that is not an automatic reply, or of the
	// last when all are, so an automatic reply never hides a person's.
	Details
}

const (
	StatusShadow    = "shadow"
	StatusFailed    = "failed"
	StatusPending   = "pending"
	StatusDelivered = "delivered"
)

// Record stores the unreported changes as events, one per object, and advances the
// cursor in the same transaction. A replayed range of changes yields no second event.
// Losses say what kept the old cursor from catching up, if anything did.
func (s *Store) Record(ctx context.Context, sub subscription.Subscription, changes []Change, position string, at time.Time, status string, losses ...Loss) ([]Event, error) {
	return s.record(ctx, sub, changes, position, at, status, false, losses...)
}

// RecordFallback is Record for a periodic fallback poll when push hints are enabled: any
// newly recorded items are counted in reconcile_catchup inside the same transaction.
func (s *Store) RecordFallback(ctx context.Context, sub subscription.Subscription, changes []Change, position string, at time.Time, status string, losses ...Loss) ([]Event, error) {
	return s.record(ctx, sub, changes, position, at, status, true, losses...)
}

func (s *Store) record(ctx context.Context, sub subscription.Subscription, changes []Change, position string, at time.Time, status string, fallback bool, losses ...Loss) ([]Event, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	events, err := s.plan(ctx, tx, sub, changes, position, at, status)
	if err != nil {
		return nil, err
	}
	items := 0
	for i := range events {
		e := &events[i]
		ids := e.ItemIDs
		items += len(ids)
		raw, _ := json.Marshal(ids)
		if err := tx.QueryRowContext(ctx, s.q(`
			INSERT INTO event (subscription_id, trigger_name, account, object_id, item_ids, position,
				idempotency_key, status, sender, subject, auto_reply, received_at, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`),
			e.SubscriptionID, e.Trigger, e.Account, e.ObjectID, string(raw), e.Position,
			e.IdempotencyKey, e.Status, e.Sender, e.Subject, e.AutoReply, s.nullTS(e.ReceivedAt), s.ts(at), s.ts(at),
		).Scan(&e.ID); err != nil {
			return nil, err
		}
		for _, id := range ids {
			if _, err := s.exec(ctx, tx,
				`INSERT INTO reported_item (subscription_id, event_id, item_id, created_at) VALUES (?, ?, ?, ?)`,
				sub.ID, e.ID, id, s.ts(at)); err != nil {
				return nil, err
			}
		}
	}
	if fallback && items > 0 {
		if _, err := s.exec(ctx, tx,
			`INSERT INTO reconcile_catchup (subscription_id, items, recorded_at, created_at) VALUES (?, ?, ?, ?)`,
			sub.ID, items, s.ts(at), s.ts(at)); err != nil {
			return nil, err
		}
	}
	if err := s.putCursor(ctx, tx, sub, position, at, losses, items); err != nil {
		return nil, err
	}
	return events, tx.Commit()
}

// Preview returns the events Record would store, without storing anything.
func (s *Store) Preview(ctx context.Context, sub subscription.Subscription, changes []Change, position, status string) ([]Event, error) {
	return s.plan(ctx, s.db, sub, changes, position, time.Now(), status)
}

// plan groups the changes not reported yet into events, one per object, in the order
// the source saw them.
func (s *Store) plan(ctx context.Context, db querier, sub subscription.Subscription, changes []Change, position string, at time.Time, status string) ([]Event, error) {
	var objects []string
	byObject := map[string][]string{}
	described := map[string]Change{}
	seen := map[string]bool{}
	for _, c := range changes {
		if seen[c.Item] {
			continue
		}
		seen[c.Item] = true
		done, err := s.reported(ctx, db, sub.ID, c.Item)
		if err != nil {
			return nil, err
		}
		if done {
			continue
		}
		if _, ok := byObject[c.Object]; !ok {
			objects = append(objects, c.Object)
		}
		if c.AutoReply == "" {
			c.AutoReply = AutoReplyUnknown
		}
		if was, ok := described[c.Object]; !ok || c.describesBetterThan(was) {
			described[c.Object] = c
		}
		byObject[c.Object] = append(byObject[c.Object], c.Item)
	}
	var events []Event
	for _, object := range objects {
		ids := byObject[object]
		events = append(events, Event{
			SubscriptionID: sub.ID,
			Identity:       sub.Identity,
			Subscription:   sub.Slug,
			Source:         sub.Source,
			Account:        sub.Account,
			Trigger:        sub.Trigger,
			ObjectID:       object,
			ItemIDs:        ids,
			Position:       position,
			IdempotencyKey: idempotencyKey(sub, object, ids[len(ids)-1]),
			Status:         status,
			CreatedAt:      at,
			Details:        described[object].Details,
		})
	}
	return events, nil
}

// The key comes from the work item (object) and its newest item, never from content,
// so a replay of the same range of changes gives the same key. The id keeps a reused
// slug apart from the archived subscription that had it.
func idempotencyKey(sub subscription.Subscription, object, newest string) string {
	return fmt.Sprintf("gna:%s:%s:%s:%d:%s:%s", sub.Identity, sub.Source, sub.Slug, sub.ID, object, newest)
}

func (s *Store) events(ctx context.Context, where string, args ...any) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`
		SELECT e.id, e.subscription_id, s.identity, s.slug, s.source, e.account, e.trigger_name, e.object_id,
			e.item_ids, e.position, e.idempotency_key, e.status, e.attempts, e.last_error, e.created_at,
			e.sender, e.subject, e.auto_reply, e.received_at, e.permanent_failures, e.next_attempt_at
		FROM event e JOIN subscription s ON s.id = e.subscription_id WHERE `+where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var items jsonText
		var created, received, next stamp
		if err := rows.Scan(&e.ID, &e.SubscriptionID, &e.Identity, &e.Subscription, &e.Source, &e.Account, &e.Trigger,
			&e.ObjectID, &items, &e.Position, &e.IdempotencyKey, &e.Status, &e.Attempts, &e.LastError, &created,
			&e.Sender, &e.Subject, &e.AutoReply, &received, &e.PermanentFailures, &next); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(items, &e.ItemIDs); err != nil {
			return nil, err
		}
		e.NextAttemptAt = next.Time
		e.CreatedAt, e.ReceivedAt = created.Time, received.Time
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Events(ctx context.Context, subscriptionID int64) ([]Event, error) {
	return s.events(ctx, `e.subscription_id = ? ORDER BY e.id`, subscriptionID)
}

// EventFilter narrows RecentEvents; empty fields match everything.
type EventFilter struct {
	Identity, Slug, Status string
}

// RecentEvents returns up to limit events matching f, newest first.
func (s *Store) RecentEvents(ctx context.Context, f EventFilter, limit int) ([]Event, error) {
	return s.events(ctx, `(CAST(? AS TEXT) = '' OR s.identity = ?) AND (CAST(? AS TEXT) = '' OR s.slug = ?)
		AND (CAST(? AS TEXT) = '' OR e.status = ?) ORDER BY e.id DESC LIMIT ?`,
		f.Identity, f.Identity, f.Slug, f.Slug, f.Status, f.Status, limit)
}

// EventCounts maps each subscription id to its number of events in each status.
func (s *Store) EventCounts(ctx context.Context) (map[int64]map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT subscription_id, status, count(*) FROM event GROUP BY subscription_id, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[int64]map[string]int{}
	for rows.Next() {
		var id int64
		var status string
		var n int
		if err := rows.Scan(&id, &status, &n); err != nil {
			return nil, err
		}
		if out[id] == nil {
			out[id] = map[string]int{}
		}
		out[id][status] = n
	}
	return out, rows.Err()
}

func (s *Store) PendingEvents(ctx context.Context, subscriptionID int64, now time.Time) ([]Event, error) {
	return s.events(ctx, `e.subscription_id = ? AND e.status = ?
		AND (e.next_attempt_at IS NULL OR e.next_attempt_at <= ?) ORDER BY e.id`, subscriptionID, StatusPending, s.ts(now))
}

// Pending says whether an event still waits to be sent; archiving can cancel it meanwhile.
func (s *Store) Pending(ctx context.Context, e Event) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT count(*) FROM event WHERE id = ? AND status = ? AND attempts = ?`), e.ID, StatusPending, e.Attempts).Scan(&n)
	return n > 0, err
}

// MarkDelivered also counts for an event that was cancelled while it was being sent.
func (s *Store) MarkDelivered(ctx context.Context, id int64) error {
	now := s.ts(time.Now())
	_, err := s.exec(ctx, s.db, `UPDATE event SET status = ?, attempts = attempts + 1, last_error = '',
		next_attempt_at = NULL, delivered_at = ?, updated_at = ? WHERE id = ? AND status <> ?`, StatusDelivered, now, now, id, StatusDelivered)
	return err
}

const permanentFailureLimit = 3

func (s *Store) MarkFailed(ctx context.Context, e Event, cause error, permanent bool, now time.Time) error {
	msg := cause.Error()
	if r := []rune(msg); len(r) > 500 {
		msg = string(r[:500])
	}
	if permanent {
		e.PermanentFailures++
	}
	status := StatusPending
	next := now.Add(min(time.Minute<<min(e.Attempts, 6), time.Hour))
	if e.PermanentFailures >= permanentFailureLimit {
		status = StatusFailed
		next = time.Time{}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	n, err := s.exec(ctx, tx, `UPDATE event SET status = ?, attempts = attempts + 1, last_error = ?,
		permanent_failures = ?, next_attempt_at = ?, updated_at = ?
		WHERE id = ? AND status = ? AND attempts = ?`, status, msg, e.PermanentFailures, s.nullTS(next), s.ts(now), e.ID, StatusPending, e.Attempts)
	if err != nil || n == 0 {
		return err
	}
	if status != StatusFailed {
		return tx.Commit()
	}
	notice := Notice{Kind: NoticeDeliveryFailed, SubscriptionID: e.SubscriptionID,
		Detail: fmt.Sprintf("Event %d failed. Check the sink, then run gna events retry --identity %s --id %d", e.ID, e.Identity, e.ID)}
	if err := s.insertNotice(ctx, tx, notice, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.logNotice(notice)
	return nil
}

func (s *Store) RetryEvent(ctx context.Context, identity string, id int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var subID int64
	query := `SELECT s.id FROM subscription s JOIN event e ON e.subscription_id = s.id
		WHERE s.identity = ? AND s.status <> 'archived' AND e.id = ? AND e.status = 'failed'`
	if s.postgres {
		query += " FOR NO KEY UPDATE OF s"
	}
	err = tx.QueryRowContext(ctx, s.q(query), identity, id).Scan(&subID)
	missing := errors.New("choose a failed event of this identity on a non-archived subscription")
	if err == sql.ErrNoRows {
		return missing
	}
	if err != nil {
		return err
	}
	n, err := s.exec(ctx, tx, `UPDATE event SET status = 'pending', permanent_failures = 0,
		next_attempt_at = NULL, last_error = '', updated_at = ?
		WHERE id = ? AND subscription_id = ? AND status = 'failed'`, s.ts(time.Now()), id, subID)
	if err != nil {
		return err
	}
	if n == 0 {
		return missing
	}
	return tx.Commit()
}

const (
	NoticeSubscriptionPaused = "subscription_paused"
	NoticeCursorExpired      = "cursor_expired"
	NoticeConnectorRevoked   = "connector_revoked"
	NoticeWatchExpiring      = "watch_expiring"
	NoticeWatchExpired       = "watch_expired"
	NoticeWatchFailed        = "watch_failed"
	NoticeDeliveryFailed     = "delivery_failed"
	NoticePushFailed         = "push_failed"
)

// Notice is something a person should hear about. It concerns one subscription, or one
// connector for connector_revoked; Identity and Subject come from that row on read.
type Notice struct {
	Kind           string
	SubscriptionID int64
	ConnectorID    int64
	Detail         string
	// Set on notices read back from the store.
	Identity, Subject string
	At                time.Time
}

func nullID(id int64) any {
	if id == 0 {
		return nil
	}
	return id
}

// Notice records n and logs it.
func (s *Store) Notice(ctx context.Context, n Notice) error {
	if err := s.insertNotice(ctx, s.db, n, time.Now()); err != nil {
		return err
	}
	s.logNotice(n)
	return nil
}

func (s *Store) insertNotice(ctx context.Context, db querier, n Notice, at time.Time) error {
	detail := cleanText(n.Detail)
	if r := []rune(detail); len(r) > 2000 {
		detail = string(r[:2000])
	}
	if at.IsZero() {
		at = time.Now()
	}
	_, err := s.exec(ctx, db, `INSERT INTO notice (kind, subscription_id, connector_id, detail, created_at) VALUES (?, ?, ?, ?, ?)`,
		n.Kind, nullID(n.SubscriptionID), nullID(n.ConnectorID), detail, s.ts(at))
	return err
}

func (s *Store) logNotice(n Notice) {
	s.log.Warn("notice", "kind", n.Kind, "subscription_id", n.SubscriptionID, "connector_id", n.ConnectorID, "detail", n.Detail)
}

func (s *Store) Notices(ctx context.Context) ([]Notice, error) {
	return s.notices(ctx, `ORDER BY n.id`)
}

// RecentNotices returns up to limit notices, newest first; an empty identity matches all.
func (s *Store) RecentNotices(ctx context.Context, identity string, limit int) ([]Notice, error) {
	return s.notices(ctx, `WHERE CAST(? AS TEXT) = '' OR COALESCE(s.identity, c.identity) = ? ORDER BY n.id DESC LIMIT ?`,
		identity, identity, limit)
}

func (s *Store) notices(ctx context.Context, tail string, args ...any) ([]Notice, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`
		SELECT n.kind, COALESCE(n.subscription_id, 0), COALESCE(n.connector_id, 0), n.detail, n.created_at,
			COALESCE(s.identity, c.identity), COALESCE(s.slug, c.kind || ':' || c.account)
		FROM notice n
		LEFT JOIN subscription s ON s.id = n.subscription_id
		LEFT JOIN connector c ON c.id = n.connector_id
		`+tail), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Notice
	for rows.Next() {
		var n Notice
		var at stamp
		if err := rows.Scan(&n.Kind, &n.SubscriptionID, &n.ConnectorID, &n.Detail, &at, &n.Identity, &n.Subject); err != nil {
			return nil, err
		}
		n.At = at.Time
		out = append(out, n)
	}
	return out, rows.Err()
}
