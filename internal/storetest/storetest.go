// Package storetest gives each test its own PostgreSQL schema.
package storetest

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/amacneil/dbmate/v2/pkg/dbmate"
	_ "github.com/amacneil/dbmate/v2/pkg/driver/postgres"

	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

var Quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// Key is a fixed test key, so a reopened database can still be decrypted.
var Key, _ = secret.Open("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=")

// DSN creates a migrated schema that survives reopening the store until the test ends.
func DSN(t *testing.T) string {
	t.Helper()
	base := os.Getenv("GNA_TEST_POSTGRES_URL")
	if base == "" {
		t.Skip("set GNA_TEST_POSTGRES_URL to run database tests")
	}
	schema := "gna_test_" + rand.Text()
	admin, err := sql.Open("pgx", base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal("invalid GNA_TEST_POSTGRES_URL")
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	m := dbmate.New(u)
	m.MigrationsDir = []string{"../../migrations"}
	m.AutoDumpSchema = false
	m.UseMigrationLock = true
	m.Log = io.Discard
	if err := m.Migrate(); err != nil {
		t.Fatal(err)
	}
	return u.String()
}

// Open opens dsn with the test key and closes it when the test ends.
func Open(t *testing.T, dsn string) *store.Store {
	t.Helper()
	db, err := store.Open(dsn, Key, Quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// Subscription stores an active Gmail subscription watching label, with an active
// connector for account owned by identity (added if missing), and returns what the
// detector runs.
func Subscription(t *testing.T, db *store.Store, identity, slug, account, label, trigger string) subscription.Subscription {
	t.Helper()
	ctx := t.Context()
	c, err := db.Connector(ctx, store.ConnectorRef("google", account))
	if errors.Is(err, store.ErrNotFound) {
		c, err = db.PutConnector(ctx, identity, "google", account,
			[]string{"https://www.googleapis.com/auth/gmail.metadata"}, map[string]string{"refresh_token": "r"})
	}
	if err != nil {
		t.Fatal(err)
	}
	spec, err := subscription.EncodeSpec("label", label)
	if err != nil {
		t.Fatal(err)
	}
	route, err := subscription.EncodeRoute(trigger)
	if err != nil {
		t.Fatal(err)
	}
	r, err := db.CreateSubscription(ctx, store.SubscriptionRecord{Identity: identity, Slug: slug, ConnectorID: c.ID,
		Source: "gmail", Spec: spec, SpecVersion: subscription.SpecVersion, RouteConfig: route,
		Status: subscription.StatusActive, ManagedBy: store.ManagedByCLI})
	if err != nil {
		t.Fatal(err)
	}
	sub, err := r.Subscription("label")
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

// Backdate makes the subscription's last sync look as if it happened at synced. Putting an
// older cursor instead would be a clock that went back, which is an outage of its own.
func Backdate(t *testing.T, dsn string, subscriptionID int64, synced time.Time) {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	res, err := db.Exec(`UPDATE subscription_cursor SET synced_at = $1 WHERE subscription_id = $2`, synced, subscriptionID)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("backdated %d cursors", n)
	}
}
