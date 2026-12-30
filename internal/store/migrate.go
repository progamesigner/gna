package store

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"strings"
)

//go:embed migrations/postgres/*.sql migrations/sqlite/*.sql
var migrationFiles embed.FS

// A migration moves the schema from version-1 to version inside one transaction. Steps
// only go forward; to undo one, add another. A step may be Go when SQL cannot do it.
type migration struct {
	version int
	up      func(context.Context, *sql.Tx, *Store) error
}

var migrations = []migration{
	{1, sqlFile("0001_baseline.sql")},
	{2, sqlFile("0002_sync_health.sql")},
	{3, sqlFile("0003_recovered_items.sql")},
	{4, sqlFile("0004_gmail_watch.sql")},
	{5, sqlFile("0005_delivery.sql")},
}

// SchemaVersion is the newest schema this build knows.
var SchemaVersion = migrations[len(migrations)-1].version

// Any constant works; it only has to be the same for every gna process.
const migrationLock = 0x676e61

// sqlFile runs the dialect's file of `;`-separated statements. Each migration has one
// file per dialect, under migrations/postgres and migrations/sqlite.
func sqlFile(name string) func(context.Context, *sql.Tx, *Store) error {
	return func(ctx context.Context, tx *sql.Tx, s *Store) error {
		dir := "sqlite"
		if s.postgres {
			dir = "postgres"
		}
		raw, err := migrationFiles.ReadFile("migrations/" + dir + "/" + name)
		if err != nil {
			return err
		}
		for stmt := range strings.SplitSeq(string(raw), ";") {
			if lines := strings.TrimSpace(stripComments(stmt)); lines == "" {
				continue
			}
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	}
}

func stripComments(stmt string) string {
	var keep []string
	for line := range strings.SplitSeq(stmt, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			keep = append(keep, line)
		}
	}
	return strings.Join(keep, "\n")
}

// migrate applies pending steps one transaction at a time. Concurrent processes wait on
// a lock (PostgreSQL advisory lock, SQLite write lock) and then see the work done.
func (s *Store) migrate(ctx context.Context) error {
	for {
		done, err := s.migrateOne(ctx)
		if err != nil || done {
			return err
		}
	}
}

func (s *Store) migrateOne(ctx context.Context) (done bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if s.postgres {
		if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '3s'`); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
			return false, err
		}
	}
	ledger := `CREATE TABLE IF NOT EXISTS schema_migration (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		version INTEGER NOT NULL CHECK (version >= 1),
		applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
		CONSTRAINT schema_migration_version_key UNIQUE (version)
	) STRICT`
	if s.postgres {
		ledger = `CREATE TABLE IF NOT EXISTS schema_migration (
		id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		version integer NOT NULL CHECK (version >= 1),
		applied_at timestamptz NOT NULL DEFAULT now(),
		CONSTRAINT schema_migration_version_key UNIQUE (version)
	)`
	}
	if _, err := tx.ExecContext(ctx, ledger); err != nil {
		return false, err
	}
	var current int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version), 0) FROM schema_migration`).Scan(&current); err != nil {
		return false, err
	}
	switch {
	case current > SchemaVersion:
		return false, fmt.Errorf("database schema is version %d, newer than this gna knows (%d); upgrade gna", current, SchemaVersion)
	case current == SchemaVersion:
		return true, tx.Commit()
	}
	m := migrations[current]
	if err := m.up(ctx, tx, s); err != nil {
		return false, fmt.Errorf("migration %d: %w", m.version, err)
	}
	if _, err := tx.ExecContext(ctx, s.q(`INSERT INTO schema_migration (version) VALUES (?)`), m.version); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.log.Info("schema migrated", "version", m.version)
	return false, nil
}
