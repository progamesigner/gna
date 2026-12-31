// Package store keeps Gná's state in PostgreSQL. Only Gná writes here.
package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/subscription"
)

//go:generate go tool jet -dsn=$DATABASE_URL -path=../db -skip-model -ignore-tables=schema_migrations

func init() {
	// Resolve tables through the connection's search_path.
	table.UseSchema("")
}

var (
	// ErrNotFound means no row has that key.
	ErrNotFound = errors.New("store: not found")
	// ErrConflict means the row changed since it was read (its version moved on).
	ErrConflict = errors.New("store: changed since read; read it again")
	// ErrUnreadable means a read failed, so its answer is unknown.
	ErrUnreadable = errors.New("store: cannot read")
)

type Store struct {
	db  *sql.DB
	box *secret.Box
	log *slog.Logger
	// OutageAfter is how long a subscription may go without a successful poll before that
	// is an outage; 0 means DefaultOutageAfter.
	OutageAfter time.Duration
}

const silence = 10 * time.Second

// conn fails when PostgreSQL stays silent, whichever query is waiting; a long reply keeps it alive.
type conn struct{ net.Conn }

func (c conn) Read(b []byte) (int, error) {
	_ = c.SetReadDeadline(time.Now().Add(silence))
	n, err := c.Conn.Read(b)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		_ = c.Close() // pgx may read again, which would start another wait
	}
	return n, err
}

func (c conn) Write(b []byte) (int, error) {
	_ = c.SetWriteDeadline(time.Now().Add(silence))
	return c.Conn.Write(b)
}

// Open prepares a connection to a database that dbmate has migrated.
func Open(dsn string, box *secret.Box, log *slog.Logger) (*Store, error) {
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	// A process that vanishes inside a transaction must not keep its row locks.
	if _, ok := cfg.RuntimeParams["idle_in_transaction_session_timeout"]; !ok {
		cfg.RuntimeParams["idle_in_transaction_session_timeout"] = "5s"
	}
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{Timeout: silence}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return conn{c}, nil
	}
	db := stdlib.OpenDB(*cfg)
	return &Store{db: db, box: box, log: log}, nil
}

func (s *Store) Close() error { return s.db.Close() }

type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func exec(ctx context.Context, db querier, stmt pg.Statement) (int64, error) {
	res, err := stmt.ExecContext(ctx, db)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func queryRow(ctx context.Context, db querier, stmt pg.Statement) *sql.Row {
	q, args := stmt.Sql()
	return db.QueryRowContext(ctx, q, args...)
}

type row interface{ Scan(...any) error }

// query returns every row of a statement, read by scan.
func query[T any](ctx context.Context, db querier, scan func(row) (T, error), stmt pg.Statement) ([]T, error) {
	q, args := stmt.Sql()
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// null is v, or NULL for its zero value.
func null[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}

// clean drops what PostgreSQL refuses to store and cuts s to n characters.
func clean(s string, n int) string {
	r := []rune(strings.ReplaceAll(strings.ToValidUTF8(s, "\ufffd"), "\x00", ""))
	return string(r[:min(len(r), n)])
}

// jsonText compacts the spaces PostgreSQL adds to jsonb.
type jsonText []byte

func (j *jsonText) Scan(v any) error {
	raw, ok := v.([]byte)
	if !ok {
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
	t := table.SubscriptionCursor
	c := Cursor{SubscriptionID: subscriptionID}
	err := queryRow(ctx, db, t.SELECT(t.SpecHash, t.Position, t.SyncedAt).WHERE(t.SubscriptionID.EQ(pg.Int64(subscriptionID)))).
		Scan(&c.SpecHash, &c.Position, &c.SyncedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &c, err
}

// putCursor returns ErrConflict when sub is no longer active or changed since it was read,
// so a worker that has not been reloaded yet cannot bring a cleared cursor back. It also
// ends the outage this sync ends; losses are what kept the old cursor from catching up.
func (s *Store) putCursor(ctx context.Context, tx *sql.Tx, sub subscription.Subscription, position string, at time.Time, baseline bool, losses []Loss, items int) error {
	if err := lockSubscription(ctx, tx, sub.ID); err != nil {
		return err
	}
	prev, err := s.cursor(ctx, tx, sub.ID)
	if err != nil {
		return err
	}
	c, t, now := table.SubscriptionCursor, table.Subscription, pg.TimestampzT(at)
	replace := pg.Bool(true)
	if baseline {
		replace = c.SpecHash.NOT_EQ(c.EXCLUDED.SpecHash)
	}
	n, err := exec(ctx, tx, c.INSERT(c.SubscriptionID, c.SpecHash, c.Position, c.SyncedAt, c.CreatedAt, c.UpdatedAt).
		QUERY(t.SELECT(t.ID, pg.String(sub.SpecHash), pg.String(position), now, now, now).
			WHERE(t.ID.EQ(pg.Int64(sub.ID)).AND(t.Version.EQ(pg.Int(int64(sub.Version)))).
				AND(t.Status.EQ(pg.String(subscription.StatusActive))))).
		ON_CONFLICT(c.SubscriptionID).DO_UPDATE(pg.SET(
		c.SpecHash.SET(c.EXCLUDED.SpecHash), c.Position.SET(c.EXCLUDED.Position),
		c.SyncedAt.SET(c.EXCLUDED.SyncedAt), c.UpdatedAt.SET(c.EXCLUDED.UpdatedAt)).WHERE(replace)))
	if err == nil && n == 0 {
		err = ErrConflict
	}
	if err != nil {
		return err
	}
	return s.endOutage(ctx, tx, sub, prev, at, losses, items)
}

// PutCursor stores a baseline. It returns ErrConflict when another process stored one first,
// because replacing that cursor would skip the mail in between.
func (s *Store) PutCursor(ctx context.Context, sub subscription.Subscription, position string, at time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.putCursor(ctx, tx, sub, position, at, true, nil, 0); err != nil {
		return err
	}
	return tx.Commit()
}

// reported returns which of the changes' items were already part of an event.
func reported(ctx context.Context, db querier, subscriptionID int64, changes []Change) (map[string]bool, error) {
	ids := make([]string, len(changes))
	for i, c := range changes {
		ids[i] = c.Item
	}
	t := table.ReportedItem
	found, err := query(ctx, db, func(r row) (id string, err error) {
		err = r.Scan(&id)
		return id, err
	}, t.SELECT(t.ItemID).WHERE(t.SubscriptionID.EQ(pg.Int64(subscriptionID)).
		AND(t.ItemID.EQ(pg.ANY(pg.StringArray(ids...))))))
	out := map[string]bool{}
	for _, id := range found {
		out[id] = true
	}
	return out, err
}

// Reported returns which of the changes' items (e.g. Gmail messages) were already part of an event.
func (s *Store) Reported(ctx context.Context, subscriptionID int64, changes []Change) (map[string]bool, error) {
	return reported(ctx, s.db, subscriptionID, changes)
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
	t, reported, catchup := table.Event, table.ReportedItem, table.ReconcileCatchup
	items := 0
	for i := range events {
		e := &events[i]
		ids := e.ItemIDs
		items += len(ids)
		raw, _ := json.Marshal(ids)
		if err := queryRow(ctx, tx, t.INSERT(t.SubscriptionID, t.TriggerName, t.Account, t.ObjectID, t.ItemIds, t.Position,
			t.IdempotencyKey, t.Status, t.Sender, t.Subject, t.AutoReply, t.ReceivedAt, t.CreatedAt, t.UpdatedAt).
			VALUES(e.SubscriptionID, e.Trigger, e.Account, e.ObjectID, string(raw), e.Position,
				e.IdempotencyKey, e.Status, e.Sender, e.Subject, e.AutoReply, null(e.ReceivedAt), at, at).
			RETURNING(t.ID)).Scan(&e.ID); err != nil {
			return nil, err
		}
		if _, err := exec(ctx, tx, reported.INSERT(reported.SubscriptionID, reported.EventID, reported.ItemID, reported.CreatedAt).
			QUERY(pg.SELECT(pg.Int64(sub.ID), pg.Int64(e.ID), pg.Func("unnest", pg.StringArray(ids...)), pg.TimestampzT(at)))); err != nil {
			return nil, err
		}
	}
	if fallback && items > 0 {
		if _, err := exec(ctx, tx, catchup.INSERT(catchup.SubscriptionID, catchup.Items, catchup.RecordedAt, catchup.CreatedAt).
			VALUES(sub.ID, items, at, at)); err != nil {
			return nil, err
		}
	}
	if err := s.putCursor(ctx, tx, sub, position, at, false, losses, items); err != nil {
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
	seen, err := reported(ctx, db, sub.ID, changes)
	if err != nil {
		return nil, err
	}
	for _, c := range changes {
		if seen[c.Item] {
			continue
		}
		seen[c.Item] = true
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

func selectEvents(where pg.BoolExpression) pg.SelectStatement {
	e, s := table.Event, table.Subscription
	return pg.SELECT(e.ID, e.SubscriptionID, s.Identity, s.Slug, s.Source, e.Account, e.TriggerName, e.ObjectID,
		e.ItemIds, e.Position, e.IdempotencyKey, e.Status, e.Attempts, e.LastError, e.CreatedAt,
		e.Sender, e.Subject, e.AutoReply, e.ReceivedAt, e.PermanentFailures, e.NextAttemptAt).
		FROM(e.INNER_JOIN(s, s.ID.EQ(e.SubscriptionID))).WHERE(where)
}

func scanEvent(r row) (Event, error) {
	var e Event
	var items []byte
	var received, next sql.NullTime
	if err := r.Scan(&e.ID, &e.SubscriptionID, &e.Identity, &e.Subscription, &e.Source, &e.Account, &e.Trigger,
		&e.ObjectID, &items, &e.Position, &e.IdempotencyKey, &e.Status, &e.Attempts, &e.LastError, &e.CreatedAt,
		&e.Sender, &e.Subject, &e.AutoReply, &received, &e.PermanentFailures, &next); err != nil {
		return e, err
	}
	e.NextAttemptAt, e.ReceivedAt = next.Time, received.Time
	err := json.Unmarshal(items, &e.ItemIDs)
	return e, err
}

func (s *Store) Events(ctx context.Context, subscriptionID int64) ([]Event, error) {
	e := table.Event
	return query(ctx, s.db, scanEvent, selectEvents(e.SubscriptionID.EQ(pg.Int64(subscriptionID))).ORDER_BY(e.ID))
}

// EventFilter narrows RecentEvents; empty fields match everything.
type EventFilter struct {
	Identity, Slug, Status string
}

// RecentEvents returns up to limit events matching f, newest first.
func (s *Store) RecentEvents(ctx context.Context, f EventFilter, limit int) ([]Event, error) {
	e := table.Event
	where := ofIdentity(f.Identity)
	if f.Slug != "" {
		where = where.AND(table.Subscription.Slug.EQ(pg.String(f.Slug)))
	}
	if f.Status != "" {
		where = where.AND(e.Status.EQ(pg.String(f.Status)))
	}
	return query(ctx, s.db, scanEvent, selectEvents(where).ORDER_BY(e.ID.DESC()).LIMIT(int64(limit)))
}

// EventCounts maps each subscription id to its number of events in each status.
func (s *Store) EventCounts(ctx context.Context) (map[int64]map[string]int, error) {
	e := table.Event
	out := map[int64]map[string]int{}
	_, err := query(ctx, s.db, func(r row) (n int, err error) {
		var id int64
		var status string
		if err := r.Scan(&id, &status, &n); err != nil {
			return 0, err
		}
		if out[id] == nil {
			out[id] = map[string]int{}
		}
		out[id][status] = n
		return n, nil
	}, e.SELECT(e.SubscriptionID, e.Status, pg.COUNT(pg.STAR)).GROUP_BY(e.SubscriptionID, e.Status))
	return out, err
}

func (s *Store) PendingEvents(ctx context.Context, subscriptionID int64, now time.Time) ([]Event, error) {
	e := table.Event
	return query(ctx, s.db, scanEvent, selectEvents(e.SubscriptionID.EQ(pg.Int64(subscriptionID)).
		AND(e.Status.EQ(pg.String(StatusPending))).
		AND(e.NextAttemptAt.IS_NULL().OR(e.NextAttemptAt.LT_EQ(pg.TimestampzT(now))))).ORDER_BY(e.ID))
}

// unsent matches e while it waits for the attempt it was read for.
func unsent(e Event) pg.BoolExpression {
	t := table.Event
	return t.ID.EQ(pg.Int64(e.ID)).AND(t.Status.EQ(pg.String(StatusPending))).AND(t.Attempts.EQ(pg.Int(int64(e.Attempts))))
}

// Pending says whether an event still waits to be sent; archiving can cancel it meanwhile.
func (s *Store) Pending(ctx context.Context, e Event) (bool, error) {
	var n int
	err := queryRow(ctx, s.db, table.Event.SELECT(pg.COUNT(pg.STAR)).WHERE(unsent(e))).Scan(&n)
	return n > 0, err
}

// MarkDelivered also counts for an event that was cancelled while it was being sent.
func (s *Store) MarkDelivered(ctx context.Context, id int64) error {
	now := time.Now()
	e := table.Event
	_, err := exec(ctx, s.db, e.UPDATE(e.Status, e.Attempts, e.LastError, e.NextAttemptAt, e.DeliveredAt, e.UpdatedAt).
		SET(StatusDelivered, e.Attempts.ADD(pg.Int(1)), "", nil, now, now).
		WHERE(e.ID.EQ(pg.Int64(id)).AND(e.Status.NOT_EQ(pg.String(StatusDelivered)))))
	return err
}

const (
	permanentFailureLimit = 3
	// undeliveredAttempts is how many failed attempts, with their delays, take about an hour.
	undeliveredAttempts = 6
)

// MarkFailed tells of an undelivered event once, and of no other until the next delivery.
func (s *Store) MarkFailed(ctx context.Context, e Event, cause error, permanent bool, now time.Time) error {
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
	t := table.Event
	n, err := exec(ctx, tx, t.UPDATE(t.Status, t.Attempts, t.LastError, t.PermanentFailures, t.NextAttemptAt, t.UpdatedAt).
		SET(status, t.Attempts.ADD(pg.Int(1)), clean(cause.Error(), 500), e.PermanentFailures, null(next), now).WHERE(unsent(e)))
	if err != nil || n == 0 {
		return err
	}
	notice := Notice{Kind: NoticeDeliveryFailed, SubscriptionID: e.SubscriptionID,
		Detail: fmt.Sprintf("Event %d failed. Check the sink, then run gna events retry --identity %s --id %d", e.ID, e.Identity, e.ID)}
	told := pg.Bool(false)
	if status != StatusFailed {
		if e.Attempts < undeliveredAttempts {
			return tx.Commit()
		}
		about := fmt.Sprintf("Huginn has not accepted event %d ", e.ID)
		notice.Detail = fmt.Sprintf("%safter %d attempts. Gná keeps trying; check the sink: %v", about, e.Attempts+1, cause)
		n := table.Notice
		told = n.Detail.LIKE(pg.String(about + "%")).OR(n.Detail.LIKE(pg.String("Huginn has not accepted %")).AND(pg.NOT(pg.EXISTS(
			t.SELECT(t.ID).WHERE(t.SubscriptionID.EQ(n.SubscriptionID).AND(t.DeliveredAt.GT(n.CreatedAt)))))))
	}
	return s.commitNoticeOnce(ctx, tx, notice, told, now)
}

func (s *Store) RetryEvent(ctx context.Context, identity string, id int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	sub, e := table.Subscription, table.Event
	failed := e.ID.EQ(pg.Int64(id)).AND(e.Status.EQ(pg.String(StatusFailed)))
	var subID int64
	err = queryRow(ctx, tx, pg.SELECT(sub.ID).FROM(sub.INNER_JOIN(e, e.SubscriptionID.EQ(sub.ID))).
		WHERE(sub.Identity.EQ(pg.String(identity)).AND(notArchived()).AND(failed)).
		FOR(pg.NO_KEY_UPDATE().OF(sub))).Scan(&subID)
	missing := errors.New("choose a failed event of this identity on a non-archived subscription")
	if err == sql.ErrNoRows {
		return missing
	}
	if err != nil {
		return err
	}
	n, err := exec(ctx, tx, e.UPDATE(e.Status, e.PermanentFailures, e.NextAttemptAt, e.LastError, e.UpdatedAt).
		SET(StatusPending, 0, nil, "", time.Now()).WHERE(failed.AND(e.SubscriptionID.EQ(pg.Int64(subID)))))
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

// Notice records n and logs it.
func (s *Store) Notice(ctx context.Context, n Notice) error {
	if err := s.insertNotice(ctx, s.db, n, time.Now()); err != nil {
		return err
	}
	s.logNotice(n)
	return nil
}

func (s *Store) insertNotice(ctx context.Context, db querier, n Notice, at time.Time) error {
	t := table.Notice
	_, err := exec(ctx, db, t.INSERT(t.Kind, t.SubscriptionID, t.ConnectorID, t.Detail, t.CreatedAt).
		VALUES(n.Kind, null(n.SubscriptionID), null(n.ConnectorID), clean(n.Detail, 2000), at))
	return err
}

// commitNoticeOnce commits tx, with n unless told matches a notice of the same subscription.
func (s *Store) commitNoticeOnce(ctx context.Context, tx *sql.Tx, n Notice, told pg.BoolExpression, at time.Time) error {
	var known int
	t := table.Notice
	if err := queryRow(ctx, tx, t.SELECT(pg.COUNT(pg.STAR)).WHERE(t.SubscriptionID.EQ(pg.Int64(n.SubscriptionID)).AND(told))).Scan(&known); err != nil {
		return err
	}
	if known > 0 {
		return tx.Commit()
	}
	if err := s.insertNotice(ctx, tx, n, at); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.logNotice(n)
	return nil
}

func (s *Store) logNotice(n Notice) {
	s.log.Warn("notice", "kind", n.Kind, "subscription_id", n.SubscriptionID, "connector_id", n.ConnectorID, "detail", n.Detail)
}

func (s *Store) Notices(ctx context.Context) ([]Notice, error) {
	return query(ctx, s.db, scanNotice, selectNotices().ORDER_BY(table.Notice.ID))
}

// RecentNotices returns up to limit notices, newest first; an empty identity matches all.
func (s *Store) RecentNotices(ctx context.Context, identity string, limit int) ([]Notice, error) {
	stmt := selectNotices().ORDER_BY(table.Notice.ID.DESC()).LIMIT(int64(limit))
	if identity != "" {
		stmt = stmt.WHERE(noticeIdentity().EQ(pg.String(identity)))
	}
	return query(ctx, s.db, scanNotice, stmt)
}

func noticeIdentity() pg.StringExpression {
	return pg.StringExp(pg.COALESCE(table.Subscription.Identity, table.Connector.Identity))
}

func selectNotices() pg.SelectStatement {
	n, s, c := table.Notice, table.Subscription, table.Connector
	return pg.SELECT(n.Kind, pg.COALESCE(n.SubscriptionID, pg.Int(0)), pg.COALESCE(n.ConnectorID, pg.Int(0)), n.Detail, n.CreatedAt,
		noticeIdentity(), pg.COALESCE(s.Slug, c.Kind.CONCAT(pg.String(":")).CONCAT(c.Account))).
		FROM(n.LEFT_JOIN(s, s.ID.EQ(n.SubscriptionID)).LEFT_JOIN(c, c.ID.EQ(n.ConnectorID)))
}

func scanNotice(r row) (Notice, error) {
	var n Notice
	err := r.Scan(&n.Kind, &n.SubscriptionID, &n.ConnectorID, &n.Detail, &n.At, &n.Identity, &n.Subject)
	return n, err
}
