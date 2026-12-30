package store_test

import (
	"database/sql"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

func versions(t *testing.T, dsn string) []int {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT version FROM schema_migration ORDER BY version")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return out
}

func TestMigrationsRunOnceAndRecordTheVersion(t *testing.T) {
	t.Parallel()
	dsn := storetest.DSN(t)
	storetest.Open(t, dsn).Close()
	storetest.Open(t, dsn).Close()
	if v := versions(t, dsn); len(v) != store.SchemaVersion || v[len(v)-1] != store.SchemaVersion {
		t.Fatalf("versions = %v, want 1 to %d", v, store.SchemaVersion)
	}
}

func TestConcurrentOpensMigrateOnce(t *testing.T) {
	t.Parallel()
	dsn := storetest.DSN(t)

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for range 4 {
		wg.Go(func() {
			db, err := store.Open(t.Context(), dsn, storetest.Key, storetest.Quiet)
			if err == nil {
				err = db.Close()
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if v := versions(t, dsn); len(v) != store.SchemaVersion {
		t.Fatalf("versions = %v", v)
	}
}

// An older gna must not write to a schema it does not know.
func TestNewerSchemaIsRefused(t *testing.T) {
	t.Parallel()
	dsn := storetest.DSN(t)
	db := storetest.Open(t, dsn)
	_ = db.Close()

	raw, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec("INSERT INTO schema_migration (version) VALUES (999)"); err != nil {
		t.Fatal(err)
	}
	_ = raw.Close()
	_, err = store.Open(t.Context(), dsn, storetest.Key, storetest.Quiet)
	if err == nil || !strings.Contains(err.Error(), "999") {
		t.Fatalf("err = %v", err)
	}
}

// A database that v0.1.x left behind keeps its cursor, events and keys, and reports no old mail.
func TestUpgradeFromSchema1(t *testing.T) {
	t.Parallel()
	dsn := storetest.DSN(t)
	ledger := `CREATE TABLE schema_migration (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, version integer NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT now(), CONSTRAINT schema_migration_version_key UNIQUE (version))`
	baseline, err := os.ReadFile("migrations/postgres/0001_baseline.sql")
	if err != nil {
		t.Fatal(err)
	}
	spec, _ := subscription.EncodeSpec("label", "L")
	route, _ := subscription.EncodeRoute("t")
	hash, err := subscription.SpecHash("gmail", 1, spec, subscription.SpecVersion)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	const synced = "2026-12-01T00:00:00.000Z"
	key := "gna:personal:gmail:billing:1:t1:m1"
	for _, stmt := range []string{string(baseline), ledger,
		`INSERT INTO schema_migration (version) VALUES (1)`,
		`INSERT INTO connector (identity, kind, account, scopes, sealed_token, status, verified_at) VALUES ('personal', 'google', 'me@example.com', '[]', 'x', 'active', '` + synced + `')`,
		`INSERT INTO subscription (identity, slug, connector_id, source, spec, spec_version, route_config) VALUES
				('personal', 'billing', 1, 'gmail', '` + string(spec) + `', 1, '` + string(route) + `'), ('personal', 'new', 1, 'gmail', '` + string(spec) + `', 1, '` + string(route) + `')`,
		`INSERT INTO subscription_cursor (subscription_id, spec_hash, position, synced_at) VALUES (1, '` + hash + `', '1000', '` + synced + `')`,
		`INSERT INTO event (subscription_id, trigger_name, account, object_id, item_ids, position, idempotency_key, status)
				VALUES (1, 't', 'me@example.com', 't1', '["m1"]', '1000', '` + key + `', 'shadow')`,
		`INSERT INTO reported_item (subscription_id, event_id, item_id) VALUES (1, 1, 'm1')`,
		`INSERT INTO notice (kind, connector_id, detail, created_at) VALUES ('connector_revoked', 1, 'old notice', '` + synced + `')`} {
		if _, err := raw.Exec(stmt); err != nil {
			t.Fatalf("%v in %s", err, stmt)
		}
	}
	_ = raw.Close()

	db := storetest.Open(t, dsn)
	ctx := t.Context()
	last := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	records, err := db.Subscriptions(ctx, "")
	if err != nil || len(records) != 2 || !records[0].TrackedSince.Equal(last) || !records[1].TrackedSince.IsZero() {
		t.Fatalf("subscriptions = %+v, %v", records, err)
	}
	sub, err := records[0].Subscription("label")
	if err != nil {
		t.Fatal(err)
	}
	if c, err := db.Cursor(ctx, sub.ID); err != nil || !c.Matches(sub) || c.Position != "1000" {
		t.Fatalf("cursor = %+v, %v", c, err)
	}
	events, err := db.Record(ctx, sub, []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t1"}}, "1001", last.Add(time.Hour), store.StatusShadow)
	if err != nil || len(events) != 1 || !slices.Equal(events[0].ItemIDs, []string{"m2"}) {
		t.Fatalf("events = %+v, %v", events, err)
	}
	all, err := db.Events(ctx, sub.ID)
	if err != nil || len(all) != 2 || all[0].IdempotencyKey != key || all[0].AutoReply != store.AutoReplyUnknown || all[0].Sender != "" ||
		!all[0].ReceivedAt.IsZero() || all[1].IdempotencyKey != "gna:personal:gmail:billing:1:t1:m2" {
		t.Fatalf("events = %+v, %v", all, err)
	}
	got := outages(t, db, sub.ID)
	if len(got) != 1 {
		t.Fatalf("outages = %+v", got)
	}
	wantOutage(t, got[0], last, last.Add(time.Hour), store.CauseNoPoll)
	notices, err := db.Notices(ctx)
	if err != nil || len(notices) != 1 || notices[0].Kind != store.NoticeConnectorRevoked || notices[0].Detail != "old notice" {
		t.Fatalf("notices after upgrade = %+v, %v", notices, err)
	}
}
