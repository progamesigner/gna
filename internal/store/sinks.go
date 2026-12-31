package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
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

func isSink(identity, trigger string) pg.BoolExpression {
	k := table.Sink
	return k.Identity.EQ(pg.String(identity)).AND(k.TriggerName.EQ(pg.String(trigger)))
}

func sinkAAD(identity, trigger string) string { return "sink:" + identity + ":" + trigger }

// PutSink stores (or replaces) the sink for identity and trigger, with its token.
func (s *Store) PutSink(ctx context.Context, identity, trigger, kind, baseURL, token string) error {
	now := time.Now()
	k := table.Sink
	_, err := exec(ctx, s.db, k.INSERT(k.Identity, k.TriggerName, k.Kind, k.BaseURL, k.SealedToken, k.CreatedAt, k.UpdatedAt).
		VALUES(identity, trigger, kind, baseURL, s.box.Seal(sinkAAD(identity, trigger), []byte(token)), now, now).
		ON_CONFLICT(k.Identity, k.TriggerName).DO_UPDATE(pg.SET(
		k.Kind.SET(k.EXCLUDED.Kind), k.BaseURL.SET(k.EXCLUDED.BaseURL), k.SealedToken.SET(k.EXCLUDED.SealedToken),
		k.UpdatedAt.SET(k.EXCLUDED.UpdatedAt))))
	return err
}

// SinkToken returns the sink for exactly this identity and trigger, with its token,
// or ErrNotFound.
func (s *Store) SinkToken(ctx context.Context, identity, trigger string) (Sink, string, error) {
	t := table.Sink
	k := Sink{Identity: identity, Trigger: trigger}
	var sealed string
	err := queryRow(ctx, s.db, t.SELECT(t.Kind, t.BaseURL, t.SealedToken, t.UpdatedAt).WHERE(isSink(identity, trigger))).
		Scan(&k.Kind, &k.BaseURL, &sealed, &k.UpdatedAt)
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
	t := table.Sink
	return query(ctx, s.db, func(r row) (Sink, error) {
		var k Sink
		err := r.Scan(&k.Identity, &k.Trigger, &k.Kind, &k.BaseURL, &k.UpdatedAt)
		return k, err
	}, t.SELECT(t.Identity, t.TriggerName, t.Kind, t.BaseURL, t.UpdatedAt).ORDER_BY(t.Identity, t.TriggerName))
}

func (s *Store) RemoveSink(ctx context.Context, identity, trigger string) error {
	n, err := exec(ctx, s.db, table.Sink.DELETE().WHERE(isSink(identity, trigger)))
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}
