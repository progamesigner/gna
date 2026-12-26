// Package storetest opens test databases: SQLite always, and PostgreSQL too when
// GNA_TEST_POSTGRES_URL names a server, each test in a schema of its own.
package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

var Quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// Key is a fixed test key, so a reopened database can still be decrypted.
var Key, _ = secret.Open("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=")

// Backend makes a database location (a DSN) that stays the same on reopen.
type Backend struct {
	Name string
	DSN  func(t *testing.T) string
}

var schemas atomic.Int64

func Backends() []Backend {
	b := []Backend{{Name: "sqlite", DSN: func(t *testing.T) string {
		return filepath.Join(t.TempDir(), "gna.db")
	}}}
	base := os.Getenv("GNA_TEST_POSTGRES_URL")
	if base == "" {
		return b
	}
	return append(b, Backend{Name: "postgres", DSN: func(t *testing.T) string {
		schema := fmt.Sprintf("gna_test_%d_%d", time.Now().UnixNano(), schemas.Add(1))
		admin, err := sql.Open("pgx", base)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = admin.Exec("DROP SCHEMA " + schema + " CASCADE")
			_ = admin.Close()
		})
		sep := "?"
		if strings.Contains(base, "?") {
			sep = "&"
		}
		return base + sep + "search_path=" + schema
	}})
}

// Open opens dsn with the test key and closes it when the test ends.
func Open(t *testing.T, dsn string) *store.Store {
	t.Helper()
	db, err := store.Open(context.Background(), dsn, Key, Quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// Each runs f once per backend as a subtest.
func Each(t *testing.T, f func(t *testing.T, dsn string)) {
	for _, b := range Backends() {
		t.Run(b.Name, func(t *testing.T) { f(t, b.DSN(t)) })
	}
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
	driver, query, value := "sqlite", `UPDATE subscription_cursor SET synced_at = ? WHERE subscription_id = ?`, any(synced.UTC().Format("2006-01-02T15:04:05.000Z"))
	if strings.HasPrefix(dsn, "postgres") {
		driver, query, value = "pgx", `UPDATE subscription_cursor SET synced_at = $1 WHERE subscription_id = $2`, synced
	} else {
		dsn = "file:" + dsn + "?_pragma=busy_timeout(5000)"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	res, err := db.Exec(query, value, subscriptionID)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("backdated %d cursors", n)
	}
}

// BackdateWatch moves a connector's stored Gmail watch expiration to expiresAt.
func BackdateWatch(t *testing.T, dsn string, connectorID int64, expiresAt time.Time) {
	t.Helper()
	driver, query, value := "sqlite", `UPDATE gmail_watch SET expires_at = ? WHERE connector_id = ?`, any(expiresAt.UTC().Format("2006-01-02T15:04:05.000Z"))
	if strings.HasPrefix(dsn, "postgres") {
		driver, query, value = "pgx", `UPDATE gmail_watch SET expires_at = $1 WHERE connector_id = $2`, expiresAt
	} else {
		dsn = "file:" + dsn + "?_pragma=busy_timeout(5000)"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	res, err := db.Exec(query, value, connectorID)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("backdated %d watches", n)
	}
}
