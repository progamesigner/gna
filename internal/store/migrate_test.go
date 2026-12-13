package store_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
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
		if _, err := raw.Exec("INSERT INTO schema_migration (version) VALUES (999)"); err != nil {
			t.Fatal(err)
		}
		_ = raw.Close()
		_, err = store.Open(t.Context(), dsn, storetest.Key, storetest.Quiet)
		if err == nil || !strings.Contains(err.Error(), "999") {
			t.Fatalf("err = %v", err)
		}
	})
}

// Migrations are split on `;`, so a comment must not hold one.
func TestMigrationCommentsHaveNoSemicolons(t *testing.T) {
	for _, dir := range []string{"postgres", "sqlite"} {
		files, _ := filepath.Glob(filepath.Join("migrations", dir, "*.sql"))
		if len(files) == 0 {
			t.Fatalf("no migrations in %s", dir)
		}
		for _, f := range files {
			raw, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			for i, line := range strings.Split(string(raw), "\n") {
				if _, comment, ok := strings.Cut(line, "--"); ok && strings.Contains(comment, ";") {
					t.Errorf("%s:%d: semicolon in a comment", f, i+1)
				}
			}
		}
	}
}

// schema describes a database's tables (columns and whether each may be NULL) and the
// indexes made with CREATE INDEX, in a form both databases can be compared in.
func schema(t *testing.T, dsn string) []string {
	t.Helper()
	storetest.Open(t, dsn).Close()
	db, err := sql.Open(driver(dsn), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	columns := `SELECT m.name || '.' || c.name || CASE WHEN c."notnull" = 1 OR c.pk = 1 THEN ' not null' ELSE '' END
		FROM sqlite_master m, pragma_table_info(m.name) c
		WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'`
	indexes := `SELECT 'index ' || name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL`
	if driver(dsn) == "pgx" {
		columns = `SELECT table_name || '.' || column_name || CASE WHEN is_nullable = 'NO' THEN ' not null' ELSE '' END
			FROM information_schema.columns WHERE table_schema = current_schema()`
		indexes = `SELECT 'index ' || indexname FROM pg_indexes WHERE schemaname = current_schema()
			AND indexname NOT IN (SELECT conname FROM pg_constraint)`
	}
	var out []string
	for _, q := range []string{columns, indexes} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, v)
		}
		rows.Close()
	}
	slices.Sort(out)
	return out
}

// The two baselines must describe one schema.
func TestSchemasAlign(t *testing.T) {
	backends := storetest.Backends()
	if len(backends) < 2 {
		t.Skip("set GNA_TEST_POSTGRES_URL to compare with PostgreSQL")
	}
	sqlite, postgres := schema(t, backends[0].DSN(t)), schema(t, backends[1].DSN(t))
	if !slices.Contains(sqlite, "index subscription_identity_slug_key") || !slices.Contains(sqlite, "subscription.version not null") {
		t.Fatalf("schema read wrong: %v", sqlite)
	}
	if !slices.Equal(sqlite, postgres) {
		t.Fatalf("schemas differ:\nsqlite   %v\npostgres %v", sqlite, postgres)
	}
}
