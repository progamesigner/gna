package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

type grant struct {
	RefreshToken string `json:"refresh_token"`
}

// rawDB opens dsn without the store, to read or write rows behind its back.
func rawDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// raw reads every stored value of one column, bypassing decryption.
func raw(t *testing.T, dsn, query string) string {
	t.Helper()
	rows, err := rawDB(t, dsn).Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var all []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		all = append(all, v)
	}
	return strings.Join(all, "\n")
}

func TestCredentialsAreEncryptedAndSurviveReopen(t *testing.T) {
	dsn := storetest.DSN(t)
	ctx := t.Context()
	db := storetest.Open(t, dsn)
	if err := db.SetCredential(ctx, "google.client", map[string]string{"client_secret": "s3cret"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.PutConnector(ctx, "personal", "google", "Me@Example.com", []string{"scope-a"}, grant{"r3fresh"}); err != nil {
		t.Fatal(err)
	}
	stored := raw(t, dsn, "SELECT sealed FROM credential") + raw(t, dsn, "SELECT sealed_token FROM connector")
	for _, plain := range []string{"s3cret", "r3fresh"} {
		if strings.Contains(stored, plain) {
			t.Fatalf("%q stored in plain text", plain)
		}
	}
	_ = db.Close()

	db = storetest.Open(t, dsn)
	var g grant
	if err := db.ConnectorToken(ctx, "google:me@example.com", &g); err != nil || g.RefreshToken != "r3fresh" {
		t.Fatalf("token = %+v, %v", g, err)
	}
	c, err := db.Connector(ctx, "google:me@example.com")
	if err != nil || c.Account != "me@example.com" || !slices.Equal(c.Scopes, []string{"scope-a"}) ||
		c.Status != store.ConnectorActive || time.Since(c.VerifiedAt) > time.Minute {
		t.Fatalf("connector = %+v, %v", c, err)
	}
}

func TestWrongKeyCannotDecrypt(t *testing.T) {
	dsn := storetest.DSN(t)
	ctx := t.Context()
	db := storetest.Open(t, dsn)
	if err := db.SetCredential(ctx, "google.client", map[string]string{"a": "b"}); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	other, _ := secret.Open(secret.NewKey())
	db, err := store.Open(dsn, other, storetest.Quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var out map[string]string
	if err := db.Credential(ctx, "google.client", &out); err == nil {
		t.Fatalf("decrypted with the wrong key: %v", out)
	}
}

func TestConnectorLifecycle(t *testing.T) {
	ctx := t.Context()
	db := storetest.Open(t, storetest.DSN(t))
	for _, a := range []string{"b@example.com", "a@example.com"} {
		if _, err := db.PutConnector(ctx, "personal", "google", a, []string{"s"}, grant{a}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.MarkConnector(ctx, "google:a@example.com", store.ConnectorRevoked); err != nil {
		t.Fatal(err)
	}
	cs, _ := db.Connectors(ctx)
	if len(cs) != 2 || cs[0].Ref() != "google:a@example.com" || cs[0].Status != store.ConnectorRevoked || cs[1].Status != store.ConnectorActive {
		t.Fatalf("connectors = %+v", cs)
	}
	// Re-authorizing replaces the token and makes the connector active again.
	if _, err := db.PutConnector(ctx, "personal", "google", "a@example.com", []string{"s"}, grant{"new"}); err != nil {
		t.Fatal(err)
	}
	var g grant
	if c, _ := db.Connector(ctx, "google:a@example.com"); c.Status != store.ConnectorActive {
		t.Fatalf("status = %s", c.Status)
	}
	if _ = db.ConnectorToken(ctx, "google:a@example.com", &g); g.RefreshToken != "new" {
		t.Fatalf("token = %+v", g)
	}
	if deleted, err := db.RemoveConnector(ctx, "google:a@example.com"); err != nil || !deleted {
		t.Fatalf("remove = %v, %v", deleted, err)
	}
	_, removeAgain := db.RemoveConnector(ctx, "google:a@example.com")
	for _, err := range []error{
		removeAgain,
		db.ConnectorToken(ctx, "google:a@example.com", &g),
		db.MarkConnector(ctx, "google:nobody", store.ConnectorActive),
		db.DeleteCredential(ctx, "nothing"),
		db.Credential(ctx, "nothing", &g),
	} {
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("err = %v", err)
		}
	}
}

func TestAFailedReadIsNotAMissingToken(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	storetest.Subscription(t, db, "personal", "billing", "me@example.com", "Label_billing", "gmail-billing")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var grant map[string]string
	if err := db.ConnectorToken(ctx, "google:me@example.com", &grant); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the failed read", err)
	}
}

// A connector that subscriptions refer to loses its token but keeps its row; adding the
// account again under the same identity brings it back.
func TestRemovingAReferencedConnectorKeepsItsRow(t *testing.T) {
	ctx := t.Context()
	db := storetest.Open(t, storetest.DSN(t))
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	deleted, err := db.RemoveConnector(ctx, "google:me@example.com")
	if err != nil || deleted {
		t.Fatalf("remove = %v, %v", deleted, err)
	}
	c, _ := db.Connector(ctx, "google:me@example.com")
	var g grant
	if c.Status != store.ConnectorRemoved || !errors.Is(db.ConnectorToken(ctx, c.Ref(), &g), store.ErrNotFound) {
		t.Fatalf("connector = %+v", c)
	}
	if err := db.MarkConnector(ctx, c.Ref(), store.ConnectorActive); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a verify revived a removed connector: %v", err)
	}
	if _, err := db.PutConnector(ctx, "personal", "google", "me@example.com", []string{"s"}, grant{"again"}); err != nil {
		t.Fatal(err)
	}
	if c, _ := db.Connector(ctx, c.Ref()); c.Status != store.ConnectorActive || c.ID != sub.ConnectorID {
		t.Fatalf("connector = %+v", c)
	}
}

func TestRecordGroupsByObjectAndNeverRepeats(t *testing.T) {
	ctx := t.Context()
	db := storetest.Open(t, storetest.DSN(t))
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	changes := []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t2"}, {Item: "m3", Object: "t1"}, {Item: "m1", Object: "t1"}}
	events, err := db.Record(ctx, sub, changes, "100", time.Now(), store.StatusShadow)
	if err != nil || len(events) != 2 || !slices.Equal(events[0].ItemIDs, []string{"m1", "m3"}) ||
		events[0].IdempotencyKey != fmt.Sprintf("gna:personal:gmail:billing:%d:t1:m3", sub.ID) {
		t.Fatalf("events = %+v, %v", events, err)
	}
	again, err := db.Record(ctx, sub, changes, "101", time.Now(), store.StatusShadow)
	if err != nil || len(again) != 0 {
		t.Fatalf("replay = %+v, %v", again, err)
	}
	if c, _ := db.Cursor(ctx, sub.ID); c == nil || c.Position != "101" || !c.Matches(sub) {
		t.Fatalf("cursor = %+v", c)
	}
	moved := sub
	moved.SpecHash = strings.Repeat("0", 64)
	if c, _ := db.Cursor(ctx, sub.ID); c.Matches(moved) {
		t.Fatal("a cursor must not match a subscription with another spec")
	}
	stored, _ := db.Events(ctx, sub.ID)
	if len(stored) != 2 || stored[1].Subscription != "billing" || stored[1].Identity != "personal" || stored[1].Trigger != "t" {
		t.Fatalf("stored = %+v", stored)
	}
}

// v0.1.0 stored keys without the subscription id. After an upgrade such an event is resent
// under its stored key, and its items are not recorded again under a new one.
func TestEventsStoredUnderOldKeysAreNotRepeated(t *testing.T) {
	dsn := storetest.DSN(t)
	ctx := t.Context()
	db := storetest.Open(t, dsn)
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	changes := []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t1"}}
	if _, err := db.Record(ctx, sub, changes, "1", time.Now(), store.StatusPending); err != nil {
		t.Fatal(err)
	}
	const old = "gna:personal:gmail:billing:t1:m2"
	if _, err := rawDB(t, dsn).Exec(`UPDATE event SET idempotency_key = '` + old + `'`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	db = storetest.Open(t, dsn)
	again, err := db.Record(ctx, sub, append(changes, store.Change{Item: "m3", Object: "t1"}), "2", time.Now(), store.StatusPending)
	if err != nil || len(again) != 1 || !slices.Equal(again[0].ItemIDs, []string{"m3"}) {
		t.Fatalf("replay = %+v, %v", again, err)
	}
	pending, err := db.PendingEvents(ctx, sub.ID, time.Now().Add(time.Minute))
	if err != nil || len(pending) != 2 || pending[0].IdempotencyKey != old || pending[1].IdempotencyKey == old {
		t.Fatalf("pending = %+v, %v", pending, err)
	}
}

func TestEventDeliveryStatus(t *testing.T) {
	ctx := t.Context()
	db := storetest.Open(t, storetest.DSN(t))
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	events, _ := db.Record(ctx, sub, []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t2"}}, "1", time.Now(), store.StatusPending)
	if err := db.MarkFailed(ctx, events[0], errors.New("503"), false, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkDelivered(ctx, events[1].ID); err != nil {
		t.Fatal(err)
	}
	pending, _ := db.PendingEvents(ctx, sub.ID, time.Now().Add(time.Minute))
	if len(pending) != 1 || pending[0].ID != events[0].ID || pending[0].Attempts != 1 || pending[0].LastError != "503" {
		t.Fatalf("pending = %+v", pending)
	}
}

func TestConnectorCannotChangeIdentity(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	if _, err := db.PutConnector(ctx, "personal", "google", "Me@Example.com", []string{"original"}, grant{"original"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.PutConnector(ctx, "company", "google", "me@example.com", []string{"replacement"}, grant{"replacement"}); err == nil ||
		!strings.Contains(err.Error(), "personal") || !strings.Contains(err.Error(), "company") {
		t.Fatalf("identity change = %v", err)
	}
	c, err := db.Connector(ctx, "google:me@example.com")
	if err != nil || c.Identity != "personal" || !slices.Equal(c.Scopes, []string{"original"}) {
		t.Fatalf("connector = %+v, %v", c, err)
	}
	var token grant
	if err := db.ConnectorToken(ctx, c.Ref(), &token); err != nil || token.RefreshToken != "original" {
		t.Fatalf("token = %+v, %v", token, err)
	}
}

// The composite foreign key makes the database itself refuse a subscription that reads
// another identity's connector, whatever the application checks.
func TestDatabaseRefusesCrossIdentityConnectors(t *testing.T) {
	dsn := storetest.DSN(t)
	db := storetest.Open(t, dsn)
	ctx := t.Context()
	c, err := db.PutConnector(ctx, "personal", "google", "me@example.com", []string{"s"}, grant{"r"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = rawDB(t, dsn).Exec(`INSERT INTO subscription (identity, slug, connector_id, source, spec, spec_version, route_config)
			VALUES ('company', 'billing', ` + strconv.FormatInt(c.ID, 10) + `, 'gmail', '{"label":"L"}', 1, '{"trigger":"t"}')`)
	if err == nil {
		t.Fatal("a company subscription read a personal connector")
	}
}

func TestIdentitiesHaveSeparateLedgers(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	subs := map[string]subscription.Subscription{}
	for _, identity := range []string{"personal", "company"} {
		s := storetest.Subscription(t, db, identity, "billing", identity+"@example.com", "L", "t")
		subs[identity] = s
		events, err := db.Record(ctx, s, []store.Change{{Item: "m1", Object: "t1"}}, identity, time.Now(), store.StatusPending)
		if err != nil || len(events) != 1 || events[0].Identity != identity || events[0].IdempotencyKey != fmt.Sprintf("gna:%s:gmail:billing:%d:t1:m1", identity, s.ID) {
			t.Fatalf("events = %+v, %v", events, err)
		}
		if again, err := db.Record(ctx, s, []store.Change{{Item: "m1", Object: "t1"}}, identity, time.Now(), store.StatusPending); err != nil || len(again) != 0 {
			t.Fatalf("replay = %+v, %v", again, err)
		}
	}
	if subs["personal"].SpecHash == subs["company"].SpecHash {
		t.Fatal("two connectors gave one spec hash")
	}
	for identity, s := range subs {
		c, err := db.Cursor(ctx, s.ID)
		if err != nil || c == nil || c.Position != identity {
			t.Fatalf("cursor = %+v, %v", c, err)
		}
		got, err := db.PendingEvents(ctx, s.ID, time.Now())
		if err != nil || len(got) != 1 || got[0].Identity != identity {
			t.Fatalf("pending = %+v, %v", got, err)
		}
	}
}

// Updates are optimistic: a writer that read an older version is refused. Leaving
// active clears the cursor; archiving frees the slug and keeps the events.
func TestSubscriptionVersionsAndArchive(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	if _, err := db.Record(ctx, sub, []store.Change{{Item: "m1", Object: "t1"}}, "1", time.Now(), store.StatusShadow); err != nil {
		t.Fatal(err)
	}
	r, err := db.SubscriptionBySlug(ctx, "personal", "billing")
	if err != nil || r.Version != 1 || r.ManagedBy != store.ManagedByCLI || r.ConnectorRef != "google:me@example.com" {
		t.Fatalf("record = %+v, %v", r, err)
	}
	stale := r
	r.Spec, _ = subscription.EncodeSpec("label", "Other")
	r, err = db.UpdateSubscription(ctx, r)
	if err != nil || r.Version != 2 {
		t.Fatalf("update = %+v, %v", r, err)
	}
	if _, err := db.UpdateSubscription(ctx, stale); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale update = %v", err)
	}
	if c, _ := db.Cursor(ctx, sub.ID); c == nil {
		t.Fatal("a spec change alone must keep the cursor; its hash starts a new baseline")
	}
	r.Status = subscription.StatusDisabled
	if r, err = db.UpdateSubscription(ctx, r); err != nil {
		t.Fatal(err)
	}
	if c, _ := db.Cursor(ctx, sub.ID); c != nil {
		t.Fatalf("disabled kept cursor %+v", c)
	}
	if active, _ := db.Subscriptions(ctx, "", subscription.StatusActive); len(active) != 0 {
		t.Fatalf("active = %+v", active)
	}
	r.Status = subscription.StatusArchived
	if r, err = db.UpdateSubscription(ctx, r); err != nil || r.ArchivedAt.IsZero() {
		t.Fatalf("archive = %+v, %v", r, err)
	}
	if _, err := db.UpdateSubscription(ctx, r); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("an archived subscription changed: %v", err)
	}
	if _, err := db.SubscriptionBySlug(ctx, "personal", "billing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("archived still found: %v", err)
	}
	again := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	if again.ID == sub.ID {
		t.Fatal("the slug was not freed")
	}
	if _, err := db.CreateSubscription(ctx, store.SubscriptionRecord{Identity: "personal", Slug: "billing"}); err == nil {
		t.Fatal("a second unarchived billing was created")
	}
	if events, _ := db.Events(ctx, sub.ID); len(events) != 1 {
		t.Fatalf("archived events = %+v", events)
	}
}

// v0.1.0 could store a cursor for a disabled subscription; enabling it still starts afresh.
func TestEnableClearsALeftoverCursor(t *testing.T) {
	dsn := storetest.DSN(t)
	db := storetest.Open(t, dsn)
	ctx := t.Context()
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	r, _ := db.SubscriptionBySlug(ctx, "personal", "billing")
	r.Status = subscription.StatusDisabled
	r, err := db.UpdateSubscription(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB(t, dsn).Exec(`INSERT INTO subscription_cursor (subscription_id, spec_hash, position, synced_at)
			VALUES (` + strconv.FormatInt(sub.ID, 10) + `, '` + sub.SpecHash + `', '1', '2026-01-01T00:00:00.000Z')`); err != nil {
		t.Fatal(err)
	}
	r.Status = subscription.StatusActive
	if _, err := db.UpdateSubscription(ctx, r); err != nil {
		t.Fatal(err)
	}
	if c, _ := db.Cursor(ctx, sub.ID); c != nil {
		t.Fatalf("enable kept cursor %+v", c)
	}
}

func TestNoticesNameTheirSubject(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	for _, n := range []store.Notice{
		{Kind: store.NoticeSubscriptionPaused, SubscriptionID: sub.ID, Detail: "paused"},
		{Kind: store.NoticeConnectorRevoked, ConnectorID: sub.ConnectorID, Detail: "revoked"},
	} {
		if err := db.Notice(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Notice(ctx, store.Notice{Kind: store.NoticeConnectorRevoked, SubscriptionID: sub.ID, Detail: "x"}); err == nil {
		t.Fatal("a connector notice about a subscription was stored")
	}
	ns, err := db.Notices(ctx)
	if err != nil || len(ns) != 2 || ns[0].Identity != "personal" || ns[0].Subject != "billing" ||
		ns[1].Subject != "google:me@example.com" || ns[1].At.IsZero() {
		t.Fatalf("notices = %+v, %v", ns, err)
	}
}

func TestFailedEventAndNoticeCommitTogether(t *testing.T) {
	dsn := storetest.DSN(t)
	ctx := t.Context()
	db := storetest.Open(t, dsn)
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	events, err := db.Record(ctx, sub, []store.Change{{Item: "a", Object: "a"}}, "1", time.Now(), store.StatusPending)
	if err != nil {
		t.Fatal(err)
	}
	read := func() store.Event {
		ev, err := db.Events(ctx, sub.ID)
		if err != nil {
			t.Fatal(err)
		}
		return ev[0]
	}
	fail := func(ev store.Event) error { return db.MarkFailed(ctx, ev, errors.New("404"), true, time.Now()) }
	for range 2 {
		if err := fail(read()); err != nil {
			t.Fatal(err)
		}
	}
	stale := read()
	restore := blockNoticeInserts(t, dsn)
	if err := fail(stale); err == nil {
		t.Fatal("expected notice failure")
	}
	restore()
	if got := read(); got.Attempts != 2 || got.Status != "pending" {
		t.Fatalf("partial failure: %+v", got)
	}
	for range 2 {
		if err := fail(stale); err != nil {
			t.Fatal(err)
		}
	}
	ns, err := db.Notices(ctx)
	if err != nil || len(ns) != 1 || read().Status != "failed" {
		t.Fatalf("notices %+v, %v", ns, err)
	}
	r, err := db.SubscriptionByID(ctx, sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	r.Status = "archived"
	if _, err := db.UpdateSubscription(ctx, r); err != nil {
		t.Fatal(err)
	}
	if db.RetryEvent(ctx, "personal", events[0].ID) == nil {
		t.Fatal("retried archived event")
	}
}

func TestSilentDatabaseFails(t *testing.T) {
	t.Parallel()
	db := storetest.Open(t, storetest.DSN(t)).DB()
	var idle string
	if err := db.QueryRow("SHOW idle_in_transaction_session_timeout").Scan(&idle); err != nil || idle != "5s" {
		t.Fatalf("idle timeout %q: %v", idle, err)
	}
	start := time.Now()
	if _, err := db.Exec("SELECT pg_sleep(15)"); err == nil || time.Since(start) > 13*time.Second {
		t.Fatal("waited past the limit", time.Since(start), err)
	}
}

// An older version may have made the attempt that first calls for a notice, and left none.
func TestUndeliveredEventsLeaveOneNotice(t *testing.T) {
	dsn := storetest.DSN(t)
	ctx := t.Context()
	db := storetest.Open(t, dsn)
	sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "L", "t")
	if _, err := db.Record(ctx, sub, []store.Change{{Item: "a", Object: "a"}, {Item: "b", Object: "b"}}, "1", time.Now(), store.StatusPending); err != nil {
		t.Fatal(err)
	}
	execWatchSQL(t, dsn, `UPDATE event SET attempts = 8`)
	fail := func(i int) error {
		ev, err := db.Events(ctx, sub.ID)
		if err != nil {
			return err
		}
		return db.MarkFailed(ctx, ev[i], errors.New("huginn: HTTP 401"), false, time.Now())
	}
	want := func(n int) {
		t.Helper()
		if ns, err := db.Notices(ctx); err != nil || len(ns) != n {
			t.Fatalf("notices = %+v, %v; want %d", ns, err, n)
		}
	}
	if err := errors.Join(fail(0), fail(1)); err != nil {
		t.Fatal(err)
	}
	want(1)

	// A delivery ends the outage. Each event still stuck is news once, not at every attempt.
	c, err := db.Record(ctx, sub, []store.Change{{Item: "c", Object: "c"}}, "2", time.Now(), store.StatusPending)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		execWatchSQL(t, dsn, `UPDATE event SET status = 'pending', delivered_at = NULL WHERE object_id = 'c'`)
		if err := errors.Join(db.MarkDelivered(ctx, c[0].ID), fail(0), fail(1)); err != nil {
			t.Fatal(err)
		}
	}
	want(2)
}
