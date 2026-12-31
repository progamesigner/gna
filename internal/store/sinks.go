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
	Identity  string
	Trigger   string
	Kind      string
	BaseURL   string
	UpdatedAt time.Time
}

func sinkAAD(identity, trigger string) string { return "sink:" + identity + ":" + trigger }

// PutSink stores (or replaces) the sink for identity and trigger, with its token.
func (s *Store) PutSink(ctx context.Context, identity, trigger, kind, baseURL, token string) error {
	now := time.Now()
	_, err := exec(ctx, s.db, `
		INSERT INTO sink (identity, trigger_name, kind, base_url, sealed_token, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $6)
		ON CONFLICT (identity, trigger_name) DO UPDATE SET
			kind = excluded.kind, base_url = excluded.base_url, sealed_token = excluded.sealed_token,
			updated_at = excluded.updated_at`,
		identity, trigger, kind, baseURL, s.box.Seal(sinkAAD(identity, trigger), []byte(token)), now)
	return err
}

// SinkToken returns the sink for exactly this identity and trigger, with its token,
// or ErrNotFound.
func (s *Store) SinkToken(ctx context.Context, identity, trigger string) (Sink, string, error) {
	k := Sink{Identity: identity, Trigger: trigger}
	var sealed string
	err := s.db.QueryRowContext(ctx, `SELECT kind, base_url, sealed_token, updated_at
		FROM sink WHERE identity = $1 AND trigger_name = $2`, identity, trigger,
	).Scan(&k.Kind, &k.BaseURL, &sealed, &k.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return k, "", ErrNotFound
	}
	if err != nil {
		return k, "", err
	}
	token, err := s.box.Open(sinkAAD(identity, trigger), sealed)
	return k, string(token), err
}

// Sinks lists every sink, without tokens, by identity and trigger.
func (s *Store) Sinks(ctx context.Context) ([]Sink, error) {
	return query(ctx, s.db, func(r row) (Sink, error) {
		var k Sink
		err := r.Scan(&k.Identity, &k.Trigger, &k.Kind, &k.BaseURL, &k.UpdatedAt)
		return k, err
	}, `SELECT identity, trigger_name, kind, base_url, updated_at FROM sink ORDER BY identity, trigger_name`)
}

func (s *Store) RemoveSink(ctx context.Context, identity, trigger string) error {
	n, err := exec(ctx, s.db, `DELETE FROM sink WHERE identity = $1 AND trigger_name = $2`, identity, trigger)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}
