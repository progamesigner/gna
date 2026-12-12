package store_test

import (
	"database/sql"
	"strings"
	"sync"
	"testing"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

func versions(t *testing.T, dsn string) []int {
	t.Helper()
	driver := "sqlite"
	if strings.HasPrefix(dsn, "postgres") {
		driver = "pgx"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query("SELECT version FROM schema_migrations ORDER BY version")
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
	storetest.Each(t, func(t *testing.T, dsn string) {
		storetest.Open(t, dsn).Close()
		storetest.Open(t, dsn).Close()
		if v := versions(t, dsn); len(v) != 1 || v[0] != store.SchemaVersion {
			t.Fatalf("versions = %v, want [%d]", v, store.SchemaVersion)
		}
	})
}

// Processes starting together (e.g. serve and a CLI command) wait for each other. The
// file already exists: SQLite fails at once when two processes first switch it to WAL.
func TestConcurrentOpensMigrateOnce(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		storetest.Open(t, dsn).Close()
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
	})
}

// An older gna must not write to a schema it does not know.
func TestNewerSchemaIsRefused(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		_ = db.Close()
		driver := "sqlite"
		if strings.HasPrefix(dsn, "postgres") {
			driver = "pgx"
		}
		raw, err := sql.Open(driver, dsn)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := raw.Exec("INSERT INTO schema_migrations (version, applied_at_ms) VALUES (999, 0)"); err != nil {
			t.Fatal(err)
		}
		_ = raw.Close()
		_, err = store.Open(t.Context(), dsn, storetest.Key, storetest.Quiet)
		if err == nil || !strings.Contains(err.Error(), "999") {
			t.Fatalf("err = %v", err)
		}
	})
}
