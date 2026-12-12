package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"strings"
	"time"

	"github.com/progamesigner/gna/internal/subscription"
)

// ErrNotFound means no credential or connector has that name.
var ErrNotFound = errors.New("store: not found")

// SetCredential encrypts v as JSON and stores it under name, replacing any old value.
// Credentials are per deployment, e.g. the Google OAuth client or the Huginn sink.
func (s *Store) SetCredential(ctx context.Context, name string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = s.exec(ctx, s.db, `
		INSERT INTO credentials (name, sealed, updated_at_ms) VALUES (?, ?, ?)
		ON CONFLICT (name) DO UPDATE SET sealed = excluded.sealed, updated_at_ms = excluded.updated_at_ms`,
		name, s.box.Seal("credential:"+name, raw), time.Now().UnixMilli())
	return err
}

// Credential decrypts the value stored under name into out, or returns ErrNotFound.
func (s *Store) Credential(ctx context.Context, name string, out any) error {
	var sealed string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT sealed FROM credentials WHERE name = ?`), name).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	raw, err := s.box.Open("credential:"+name, sealed)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func (s *Store) DeleteCredential(ctx context.Context, name string) error {
	n, err := s.exec(ctx, s.db, `DELETE FROM credentials WHERE name = ?`, name)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

// Connector is one authorized account of one kind, e.g. a Gmail address. Its token is
// stored encrypted and read only through ConnectorToken.
type Connector struct {
	Identity   string
	ID         string
	Kind       string
	Account    string
	Scopes     []string
	Status     string
	VerifiedAt time.Time
	CreatedAt  time.Time
}

const (
	ConnectorActive = "active"
	// Revoked means the provider refused the token; a person must authorize again.
	ConnectorRevoked = "revoked"
)

// ConnectorID is the stable id of a kind's account.
func ConnectorID(kind, account string) string { return kind + ":" + strings.ToLower(account) }

// PutConnector stores (or replaces) a connector and its encrypted token, as active
// and verified now.
func (s *Store) PutConnector(ctx context.Context, identity, kind, account string, scopes []string, token any) (Connector, error) {
	if err := subscription.ValidateIdentity(identity); err != nil {
		return Connector{}, err
	}
	raw, err := json.Marshal(token)
	if err != nil {
		return Connector{}, err
	}
	now := time.Now()
	c := Connector{Identity: identity, ID: ConnectorID(kind, account), Kind: kind, Account: strings.ToLower(account),
		Scopes: scopes, Status: ConnectorActive, VerifiedAt: now, CreatedAt: now}
	n, err := s.exec(ctx, s.db, `
		INSERT INTO connectors (id, identity, kind, account, scopes, sealed, status, verified_at_ms, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (id) DO UPDATE SET
			scopes = excluded.scopes, sealed = excluded.sealed, status = excluded.status,
			verified_at_ms = excluded.verified_at_ms, updated_at_ms = excluded.updated_at_ms
		WHERE connectors.identity = excluded.identity`,
		c.ID, c.Identity, c.Kind, c.Account, strings.Join(scopes, " "), s.box.Seal("connector:"+c.ID, raw),
		c.Status, now.UnixMilli(), now.UnixMilli(), now.UnixMilli())
	if err == nil && n == 0 {
		owner, readErr := s.Connector(ctx, c.ID)
		if readErr != nil {
			return Connector{}, readErr
		}
		return Connector{}, fmt.Errorf("connector %s belongs to identity %s, cannot add under identity %s", c.ID, owner.Identity, identity)
	}
	return c, err
}

const connectorColumns = `id, identity, kind, account, scopes, status, verified_at_ms, created_at_ms`

func scanConnector(row interface{ Scan(...any) error }) (Connector, error) {
	var c Connector
	var scopes string
	var verified, created int64
	if err := row.Scan(&c.ID, &c.Identity, &c.Kind, &c.Account, &scopes, &c.Status, &verified, &created); err != nil {
		return c, err
	}
	c.Scopes = strings.Fields(scopes)
	c.VerifiedAt, c.CreatedAt = time.UnixMilli(verified), time.UnixMilli(created)
	return c, nil
}

func (s *Store) Connector(ctx context.Context, id string) (Connector, error) {
	c, err := scanConnector(s.db.QueryRowContext(ctx,
		s.q(`SELECT `+connectorColumns+` FROM connectors WHERE id = ?`), id))
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) Connectors(ctx context.Context) ([]Connector, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+connectorColumns+` FROM connectors ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Connector
	for rows.Next() {
		c, err := scanConnector(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ConnectorToken decrypts a connector's token into out.
func (s *Store) ConnectorToken(ctx context.Context, id string, out any) error {
	var sealed string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT sealed FROM connectors WHERE id = ?`), id).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	raw, err := s.box.Open("connector:"+id, sealed)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// MarkConnector records a verification result: active and verified now, or revoked.
func (s *Store) MarkConnector(ctx context.Context, id, status string) error {
	now := time.Now().UnixMilli()
	query := `UPDATE connectors SET status = ?, updated_at_ms = ? WHERE id = ?`
	args := []any{status, now, id}
	if status == ConnectorActive {
		query = `UPDATE connectors SET status = ?, updated_at_ms = ?, verified_at_ms = ? WHERE id = ?`
		args = []any{status, now, now, id}
	}
	n, err := s.exec(ctx, s.db, query, args...)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

func (s *Store) DeleteConnector(ctx context.Context, id string) error {
	n, err := s.exec(ctx, s.db, `DELETE FROM connectors WHERE id = ?`, id)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}
