package store

import (
	"context"
	"embed"
	"fmt"
)

//go:embed migrations/postgres/*.sql
var migrationFiles embed.FS

type migration struct {
	version int
	file    string
}

var migrations = []migration{
	{1, "0001_baseline.sql"},
	{2, "0002_sync_health.sql"},
	{3, "0003_recovered_items.sql"},
	{4, "0004_gmail_watch.sql"},
	{5, "0005_delivery.sql"},
}

// SchemaVersion is the newest schema this build knows.
var SchemaVersion = migrations[len(migrations)-1].version

// Any constant works; it only has to be the same for every gna process.
const migrationLock = 0x676e61

// The advisory lock serializes concurrent opens one migration at a time.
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
	if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout = '3s'`); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLock); err != nil {
		return false, err
	}
	ledger := `CREATE TABLE IF NOT EXISTS schema_migration (
		id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		version integer NOT NULL CHECK (version >= 1),
		applied_at timestamptz NOT NULL DEFAULT now(),
		CONSTRAINT schema_migration_version_key UNIQUE (version)
	)`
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
	raw, err := migrationFiles.ReadFile("migrations/postgres/" + m.file)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
		return false, fmt.Errorf("migration %d: %w", m.version, err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migration (version) VALUES ($1)`, m.version); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	s.log.Info("schema migrated", "version", m.version)
	return false, nil
}
