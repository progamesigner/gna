// Package store keeps Gná's state in SQLite or PostgreSQL: per-subscription cursors,
// reported messages, the event outbox, notices, and encrypted credentials. Only Gná
// writes here. Queries use the SQL both databases accept, written with `?`.
package store

import (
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

type Store struct {
	db       *sql.DB
	postgres bool
	box      *secret.Box
	log      *slog.Logger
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
}

func (s *Store) exec(ctx context.Context, db querier, query string, args ...any) (int64, error) {
	res, err := db.ExecContext(ctx, s.q(query), args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Cursor is the last version of a subscription's source that Gná processed.
type Cursor struct {
	Identity       string
	SubscriptionID string
	Source         string
	Account        string
	Filter         string
	Version        string
	SyncedAt       time.Time
}

// Matches says whether the cursor still belongs to sub; a changed subscription
// starts over from a fresh baseline.
func (c *Cursor) Matches(sub subscription.Subscription) bool {
	return c != nil && c.Identity == sub.Identity && c.Source == sub.Source && c.Account == sub.Account && c.Filter == sub.Filter
}

// Cursor returns the subscription's cursor, or nil before its baseline.
func (s *Store) Cursor(ctx context.Context, identity, id string) (*Cursor, error) {
	c := Cursor{Identity: identity, SubscriptionID: id}
	var ms int64
	err := s.db.QueryRowContext(ctx,
		s.q(`SELECT source, account, filter, version, synced_at_ms FROM cursors WHERE identity = ? AND subscription_id = ?`), identity, id,
	).Scan(&c.Source, &c.Account, &c.Filter, &c.Version, &ms)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	c.SyncedAt = time.UnixMilli(ms)
	return &c, err
}

func (s *Store) putCursor(ctx context.Context, db querier, sub subscription.Subscription, version string, at time.Time) error {
	if err := subscription.ValidateIdentity(sub.Identity); err != nil {
		return err
	}
	_, err := s.exec(ctx, db, `
		INSERT INTO cursors (identity, subscription_id, source, account, filter, version, synced_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (identity, subscription_id) DO UPDATE SET
			source = excluded.source, account = excluded.account, filter = excluded.filter,
			version = excluded.version, synced_at_ms = excluded.synced_at_ms`,
		sub.Identity, sub.ID, sub.Source, sub.Account, sub.Filter, version, at.UnixMilli())
	return err
}

func (s *Store) PutCursor(ctx context.Context, sub subscription.Subscription, version string, at time.Time) error {
	return s.putCursor(ctx, s.db, sub, version, at)
}

func (s *Store) DeleteCursor(ctx context.Context, identity, id string) error {
	_, err := s.exec(ctx, s.db, `DELETE FROM cursors WHERE identity = ? AND subscription_id = ?`, identity, id)
	return err
}

func (s *Store) reported(ctx context.Context, db querier, identity, subID, itemID string) (bool, error) {
	var n int
	err := db.QueryRowContext(ctx,
		s.q(`SELECT count(*) FROM reported_items WHERE identity = ? AND subscription_id = ? AND item_id = ?`), identity, subID, itemID,
	).Scan(&n)
	return n > 0, err
}

// Reported says whether an item (e.g. a Gmail message) was already part of an event.
func (s *Store) Reported(ctx context.Context, identity, subID, itemID string) (bool, error) {
	return s.reported(ctx, s.db, identity, subID, itemID)
}

// Change is one item that may be new, inside the object it belongs to (a message in a
// thread, an event in a calendar), in the order the source saw it.
type Change struct {
	Item   string
	Object string
}

// Event is what Gná reports: new items in one object, at one source version.
type Event struct {
	Identity       string
	ID             int64
	SubscriptionID string
	Source         string
	Account        string
	Trigger        string
	ObjectID       string
	ItemIDs        []string
	Version        string
	IdempotencyKey string
	Status         string
	Attempts       int
	LastError      string
}

const (
	StatusShadow    = "shadow"
	StatusPending   = "pending"
	StatusDelivered = "delivered"
)

// Record stores the unreported changes as events, one per object, and advances the
// cursor in the same transaction. A replayed range of changes yields no second event.
func (s *Store) Record(ctx context.Context, sub subscription.Subscription, changes []Change, version string, at time.Time, status string) ([]Event, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var objects []string
	byObject := map[string][]string{}
	seen := map[string]bool{}
	for _, c := range changes {
		if seen[c.Item] {
			continue
		}
		seen[c.Item] = true
		done, err := s.reported(ctx, tx, sub.Identity, sub.ID, c.Item)
		if err != nil {
			return nil, err
		}
		if done {
			continue
		}
		if _, ok := byObject[c.Object]; !ok {
			objects = append(objects, c.Object)
		}
		byObject[c.Object] = append(byObject[c.Object], c.Item)
	}

	var events []Event
	for _, object := range objects {
		ids := byObject[object]
		e := Event{
			Identity:       sub.Identity,
			SubscriptionID: sub.ID,
			Source:         sub.Source,
			Account:        sub.Account,
			Trigger:        sub.Trigger,
			ObjectID:       object,
			ItemIDs:        ids,
			Version:        version,
			IdempotencyKey: idempotencyKey(sub, object, ids[len(ids)-1]),
			Status:         status,
		}
		raw, _ := json.Marshal(ids)
		if err := tx.QueryRowContext(ctx, s.q(`
			INSERT INTO events (identity, subscription_id, source, account, trigger_name, object_id, item_ids, version,
				idempotency_key, status, created_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`),
			e.Identity, e.SubscriptionID, e.Source, e.Account, e.Trigger, e.ObjectID, string(raw), e.Version,
			e.IdempotencyKey, e.Status, at.UnixMilli(),
		).Scan(&e.ID); err != nil {
			return nil, err
		}
		for _, id := range ids {
			if _, err := s.exec(ctx, tx,
				`INSERT INTO reported_items (identity, subscription_id, item_id, object_id, event_id) VALUES (?, ?, ?, ?, ?)`,
				sub.Identity, sub.ID, id, object, e.ID); err != nil {
				return nil, err
			}
		}
		events = append(events, e)
	}
	if err := s.putCursor(ctx, tx, sub, version, at); err != nil {
		return nil, err
	}
	return events, tx.Commit()
}

// The key comes from the work item (object) and its newest item, never from content,
// so a replay of the same range of changes gives the same key.
func idempotencyKey(sub subscription.Subscription, object, newest string) string {
	return fmt.Sprintf("gna:%s:%s:%s:%s:%s", sub.Identity, sub.Source, sub.ID, object, newest)
}

func (s *Store) events(ctx context.Context, where string, args ...any) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`
		SELECT id, identity, subscription_id, source, account, trigger_name, object_id, item_ids, version,
			idempotency_key, status, attempts, last_error
		FROM events WHERE `+where+` ORDER BY id`), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		var raw string
		if err := rows.Scan(&e.ID, &e.Identity, &e.SubscriptionID, &e.Source, &e.Account, &e.Trigger, &e.ObjectID, &raw,
			&e.Version, &e.IdempotencyKey, &e.Status, &e.Attempts, &e.LastError); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(raw), &e.ItemIDs); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Events(ctx context.Context, identity, subID string) ([]Event, error) {
	return s.events(ctx, `identity = ? AND subscription_id = ?`, identity, subID)
}

func (s *Store) PendingEvents(ctx context.Context, identity, subID string) ([]Event, error) {
	return s.events(ctx, `identity = ? AND subscription_id = ? AND status = ?`, identity, subID, StatusPending)
}

func (s *Store) MarkDelivered(ctx context.Context, id int64) error {
	_, err := s.exec(ctx, s.db,
		`UPDATE events SET status = ?, attempts = attempts + 1, last_error = '' WHERE id = ?`, StatusDelivered, id)
	return err
}

func (s *Store) MarkFailed(ctx context.Context, id int64, cause error) error {
	msg := cause.Error()
	if len(msg) > 500 {
		msg = msg[:500]
	}
	_, err := s.exec(ctx, s.db, `UPDATE events SET attempts = attempts + 1, last_error = ? WHERE id = ?`, msg, id)
	return err
}

type Notice struct {
	Identity string
	Kind     string
	Subject  string
	Detail   string
}

// Notice records something Hanhan should hear about and logs it.
func (s *Store) Notice(ctx context.Context, identity, kind, subject, detail string) error {
	s.log.Warn("notice", "identity", identity, "kind", kind, "subject", subject, "detail", detail)
	_, err := s.exec(ctx, s.db,
		`INSERT INTO notices (identity, kind, subject, detail, created_at_ms) VALUES (?, ?, ?, ?, ?)`,
		identity, kind, subject, detail, time.Now().UnixMilli())
	return err
}

func (s *Store) Notices(ctx context.Context) ([]Notice, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT identity, kind, subject, detail FROM notices ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Notice
	for rows.Next() {
		var n Notice
		if err := rows.Scan(&n.Identity, &n.Kind, &n.Subject, &n.Detail); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}
