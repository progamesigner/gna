package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/progamesigner/gna/internal/subscription"
)

// SetCredential encrypts v as JSON and stores it under name, replacing any old value.
// Credentials are per deployment, e.g. the Google OAuth client.
func (s *Store) SetCredential(ctx context.Context, name string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	now := s.ts(time.Now())
	_, err = s.exec(ctx, s.db, `
		INSERT INTO credential (name, sealed, created_at, updated_at) VALUES (?, ?, ?, ?)
		ON CONFLICT (name) DO UPDATE SET sealed = excluded.sealed, updated_at = excluded.updated_at`,
		name, s.box.Seal("credential:"+name, raw), now, now)
	return err
}

// Credential decrypts the value stored under name into out, or returns ErrNotFound.
func (s *Store) Credential(ctx context.Context, name string, out any) error {
	var sealed string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT sealed FROM credential WHERE name = ?`), name).Scan(&sealed)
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
	n, err := s.exec(ctx, s.db, `DELETE FROM credential WHERE name = ?`, name)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

// HasCredential reports whether a credential with name is stored, without decrypting it.
func (s *Store) HasCredential(ctx context.Context, name string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, s.q(`SELECT count(*) FROM credential WHERE name = ?`), name).Scan(&n)
	return n > 0, err
}

// Connector is one authorized account of one kind, e.g. a Gmail address. Its token is
// stored encrypted and read only through ConnectorToken.
type Connector struct {
	ID         int64
	Identity   string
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
	// Removed means a person removed it; its token is gone, its row stays for references.
	ConnectorRemoved = "removed"
)

// ConnectorRef is how people name a connector: its kind and account, e.g. google:me@example.com.
func ConnectorRef(kind, account string) string { return kind + ":" + strings.ToLower(account) }

// Ref is the connector's ConnectorRef.
func (c Connector) Ref() string { return ConnectorRef(c.Kind, c.Account) }

func parseRef(ref string) (kind, account string, err error) {
	kind, account, ok := strings.Cut(ref, ":")
	if !ok || kind == "" || account == "" {
		return "", "", fmt.Errorf("%q is not kind:account: %w", ref, ErrNotFound)
	}
	return kind, strings.ToLower(account), nil
}

// PutConnector stores (or replaces) a connector and its encrypted token, as active
// and verified now. An account stays with the identity that first added it.
func (s *Store) PutConnector(ctx context.Context, identity, kind, account string, scopes []string, token any) (Connector, error) {
	if err := subscription.ValidateIdentity(identity); err != nil {
		return Connector{}, err
	}
	raw, err := json.Marshal(token)
	if err != nil {
		return Connector{}, err
	}
	if scopes == nil {
		scopes = []string{}
	}
	scopesJSON, _ := json.Marshal(scopes)
	now := time.Now()
	c := Connector{Identity: identity, Kind: kind, Account: strings.ToLower(account), Scopes: scopes,
		Status: ConnectorActive, VerifiedAt: now, CreatedAt: now}
	ts := s.ts(now)
	n, err := s.exec(ctx, s.db, `
		INSERT INTO connector (identity, kind, account, scopes, sealed_token, status, verified_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (kind, account) DO UPDATE SET
			scopes = excluded.scopes, sealed_token = excluded.sealed_token, status = excluded.status,
			verified_at = excluded.verified_at, updated_at = excluded.updated_at
		WHERE connector.identity = excluded.identity`,
		c.Identity, c.Kind, c.Account, string(scopesJSON), s.box.Seal("connector:"+c.Ref(), raw),
		c.Status, ts, ts, ts)
	if err != nil {
		return Connector{}, err
	}
	stored, err := s.Connector(ctx, c.Ref())
	if err != nil {
		return Connector{}, err
	}
	if n == 0 || stored.Identity != identity {
		return Connector{}, fmt.Errorf("connector %s belongs to identity %s, cannot add under identity %s", c.Ref(), stored.Identity, identity)
	}
	return stored, nil
}

const connectorColumns = `id, identity, kind, account, scopes, status, verified_at, created_at`

func scanConnector(row interface{ Scan(...any) error }) (Connector, error) {
	var c Connector
	var scopes jsonText
	var verified, created stamp
	if err := row.Scan(&c.ID, &c.Identity, &c.Kind, &c.Account, &scopes, &c.Status, &verified, &created); err != nil {
		return c, err
	}
	if err := json.Unmarshal(scopes, &c.Scopes); err != nil {
		return c, err
	}
	c.VerifiedAt, c.CreatedAt = verified.Time, created.Time
	return c, nil
}

// Connector reads a connector by its ref, e.g. google:me@example.com.
func (s *Store) Connector(ctx context.Context, ref string) (Connector, error) {
	kind, account, err := parseRef(ref)
	if err != nil {
		return Connector{}, err
	}
	c, err := scanConnector(s.db.QueryRowContext(ctx,
		s.q(`SELECT `+connectorColumns+` FROM connector WHERE kind = ? AND account = ?`), kind, account))
	if errors.Is(err, sql.ErrNoRows) {
		return c, ErrNotFound
	}
	return c, err
}

func (s *Store) Connectors(ctx context.Context) ([]Connector, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+connectorColumns+` FROM connector ORDER BY kind, account`)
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

// ConnectorToken decrypts a connector's token into out. A removed connector has none.
func (s *Store) ConnectorToken(ctx context.Context, ref string, out any) error {
	kind, account, err := parseRef(ref)
	if err != nil {
		return err
	}
	var sealed string
	err = s.db.QueryRowContext(ctx, s.q(`SELECT sealed_token FROM connector WHERE kind = ? AND account = ?`), kind, account).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) || sealed == "" {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	raw, err := s.box.Open("connector:"+ConnectorRef(kind, account), sealed)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

// RevokeConnector marks an active connector revoked if its token is still the refused
// one, and says whether it did. A token stored since then has not been refused.
func (s *Store) RevokeConnector(ctx context.Context, ref string, refused any) (bool, error) {
	kind, account, err := parseRef(ref)
	if err != nil {
		return false, err
	}
	token, err := json.Marshal(refused)
	if err != nil {
		return false, err
	}
	var sealed string
	if err := s.db.QueryRowContext(ctx, s.q(`SELECT sealed_token FROM connector WHERE kind = ? AND account = ?`),
		kind, account).Scan(&sealed); err != nil || sealed == "" {
		return false, err
	}
	stored, err := s.box.Open("connector:"+ConnectorRef(kind, account), sealed)
	if err != nil || !bytes.Equal(stored, token) {
		return false, err
	}
	n, err := s.exec(ctx, s.db, `UPDATE connector SET status = ?, updated_at = ?
		WHERE kind = ? AND account = ? AND sealed_token = ? AND status = ?`,
		ConnectorRevoked, s.ts(time.Now()), kind, account, sealed, ConnectorActive)
	return n > 0, err
}

// MarkConnector records a verification result: active and verified now, or revoked.
// A removed connector stays removed until it is added again.
func (s *Store) MarkConnector(ctx context.Context, ref, status string) error {
	kind, account, err := parseRef(ref)
	if err != nil {
		return err
	}
	now := s.ts(time.Now())
	query := `UPDATE connector SET status = ?, updated_at = ? WHERE kind = ? AND account = ? AND status <> 'removed'`
	args := []any{status, now, kind, account}
	if status == ConnectorActive {
		query = `UPDATE connector SET status = ?, updated_at = ?, verified_at = ? WHERE kind = ? AND account = ? AND status <> 'removed'`
		args = []any{status, now, now, kind, account}
	}
	n, err := s.exec(ctx, s.db, query, args...)
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

// RemoveConnector deletes a connector nothing refers to. One that subscriptions or
// notices still refer to is marked removed and its token erased instead.
func (s *Store) RemoveConnector(ctx context.Context, ref string) (deleted bool, err error) {
	c, err := s.Connector(ctx, ref)
	if err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	var refs int
	if err := tx.QueryRowContext(ctx, s.q(`SELECT
		(SELECT count(*) FROM subscription WHERE connector_id = ?) + (SELECT count(*) FROM notice WHERE connector_id = ?)`),
		c.ID, c.ID).Scan(&refs); err != nil {
		return false, err
	}
	if refs == 0 {
		_, err = s.exec(ctx, tx, `DELETE FROM connector WHERE id = ?`, c.ID)
	} else {
		_, err = s.exec(ctx, tx, `UPDATE connector SET status = ?, sealed_token = '', updated_at = ? WHERE id = ?`,
			ConnectorRemoved, s.ts(time.Now()), c.ID)
	}
	if err != nil {
		return false, err
	}
	return refs == 0, tx.Commit()
}
