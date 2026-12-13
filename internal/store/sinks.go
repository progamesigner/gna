package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Sink is where one identity's events for one trigger go. Its token is stored
// encrypted and read only through SinkToken.
type Sink struct {
	ID        int64
	Identity  string
	Trigger   string
	Kind      string
	BaseURL   string
	CreatedAt time.Time
	UpdatedAt time.Time
}

func sinkAAD(identity, trigger string) string { return "sink:" + identity + ":" + trigger }

// PutSink stores (or replaces) the sink for identity and trigger, with its token.
func (s *Store) PutSink(ctx context.Context, identity, trigger, kind, baseURL, token string) error {
	now := s.ts(time.Now())
	_, err := s.exec(ctx, s.db, `
		INSERT INTO sink (identity, trigger_name, kind, base_url, sealed_token, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (identity, trigger_name) DO UPDATE SET
			kind = excluded.kind, base_url = excluded.base_url, sealed_token = excluded.sealed_token,
			updated_at = excluded.updated_at`,
		identity, trigger, kind, baseURL, s.box.Seal(sinkAAD(identity, trigger), []byte(token)), now, now)
	return err
}

// SinkToken returns the sink for exactly this identity and trigger, with its token,
// or ErrNotFound.
func (s *Store) SinkToken(ctx context.Context, identity, trigger string) (Sink, string, error) {
	k := Sink{Identity: identity, Trigger: trigger}
	var sealed string
	var created, updated stamp
	err := s.db.QueryRowContext(ctx, s.q(`SELECT id, kind, base_url, sealed_token, created_at, updated_at
		FROM sink WHERE identity = ? AND trigger_name = ?`), identity, trigger,
	).Scan(&k.ID, &k.Kind, &k.BaseURL, &sealed, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return k, "", ErrNotFound
	}
	if err != nil {
		return k, "", err
	}
	k.CreatedAt, k.UpdatedAt = created.Time, updated.Time
	token, err := s.box.Open(sinkAAD(identity, trigger), sealed)
	return k, string(token), err
}

// Sinks lists every sink, without tokens, by identity and trigger.
func (s *Store) Sinks(ctx context.Context) ([]Sink, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, identity, trigger_name, kind, base_url, created_at, updated_at
		FROM sink ORDER BY identity, trigger_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Sink
	for rows.Next() {
		var k Sink
		var created, updated stamp
		if err := rows.Scan(&k.ID, &k.Identity, &k.Trigger, &k.Kind, &k.BaseURL, &created, &updated); err != nil {
			return nil, err
		}
		k.CreatedAt, k.UpdatedAt = created.Time, updated.Time
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *Store) RemoveSink(ctx context.Context, identity, trigger string) error {
	n, err := s.exec(ctx, s.db, `DELETE FROM sink WHERE identity = ? AND trigger_name = ?`, identity, trigger)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}
