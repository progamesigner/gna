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

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
	"github.com/progamesigner/gna/internal/subscription"
)

// SetCredential encrypts v as JSON and stores it under name, replacing any old value.
// Credentials are per deployment, e.g. the Google OAuth client.
func (s *Store) SetCredential(ctx context.Context, name string, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	now := time.Now()
	c := table.Credential
	_, err = exec(ctx, s.db, c.INSERT(c.Name, c.Sealed, c.CreatedAt, c.UpdatedAt).
		VALUES(name, s.box.Seal("credential:"+name, raw), now, now).
		ON_CONFLICT(c.Name).DO_UPDATE(pg.SET(c.Sealed.SET(c.EXCLUDED.Sealed), c.UpdatedAt.SET(c.EXCLUDED.UpdatedAt))))
	return err
}

// Credential decrypts the value stored under name into out, or returns ErrNotFound.
func (s *Store) Credential(ctx context.Context, name string, out any) error {
	c := table.Credential
	var sealed string
	err := queryRow(ctx, s.db, c.SELECT(c.Sealed).WHERE(c.Name.EQ(pg.String(name)))).Scan(&sealed)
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
	c := table.Credential
	n, err := exec(ctx, s.db, c.DELETE().WHERE(c.Name.EQ(pg.String(name))))
	if err == nil && n == 0 {
		err = ErrNotFound
	}
	return err
}

// HasCredential reports whether a credential with name is stored, without decrypting it.
func (s *Store) HasCredential(ctx context.Context, name string) (bool, error) {
	c := table.Credential
	var n int
	err := queryRow(ctx, s.db, c.SELECT(pg.COUNT(pg.STAR)).WHERE(c.Name.EQ(pg.String(name)))).Scan(&n)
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

func isConnector(kind, account string) pg.BoolExpression {
	c := table.Connector
	return c.Kind.EQ(pg.String(kind)).AND(c.Account.EQ(pg.String(account)))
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
		Status: ConnectorActive, VerifiedAt: now}
	t := table.Connector
	n, err := exec(ctx, s.db, t.INSERT(t.Identity, t.Kind, t.Account, t.Scopes, t.SealedToken, t.Status, t.VerifiedAt, t.CreatedAt, t.UpdatedAt).
		VALUES(c.Identity, c.Kind, c.Account, string(scopesJSON), s.box.Seal("connector:"+c.Ref(), raw), c.Status, now, now, now).
		ON_CONFLICT(t.Kind, t.Account).DO_UPDATE(pg.SET(
		t.Scopes.SET(t.EXCLUDED.Scopes), t.SealedToken.SET(t.EXCLUDED.SealedToken), t.Status.SET(t.EXCLUDED.Status),
		t.VerifiedAt.SET(t.EXCLUDED.VerifiedAt), t.UpdatedAt.SET(t.EXCLUDED.UpdatedAt),
	).WHERE(t.Identity.EQ(t.EXCLUDED.Identity))))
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

func selectConnectors() pg.SelectStatement {
	c := table.Connector
	return c.SELECT(c.ID, c.Identity, c.Kind, c.Account, c.Scopes, c.Status, c.VerifiedAt)
}

func scanConnector(r row) (Connector, error) {
	var c Connector
	var scopes []byte
	if err := r.Scan(&c.ID, &c.Identity, &c.Kind, &c.Account, &scopes, &c.Status, &c.VerifiedAt); err != nil {
		return c, err
	}
	err := json.Unmarshal(scopes, &c.Scopes)
	return c, err
}

// Connector reads a connector by its ref, e.g. google:me@example.com.
func (s *Store) Connector(ctx context.Context, ref string) (Connector, error) {
	kind, account, err := parseRef(ref)
	if err != nil {
		return Connector{}, err
	}
	c, err := scanConnector(queryRow(ctx, s.db, selectConnectors().WHERE(isConnector(kind, account))))
	if errors.Is(err, sql.ErrNoRows) {
		return c, fmt.Errorf("%w: connector %s, see gna connector list", ErrNotFound, ref)
	}
	return c, err
}

func (s *Store) Connectors(ctx context.Context) ([]Connector, error) {
	return query(ctx, s.db, scanConnector, selectConnectors().ORDER_BY(table.Connector.Kind, table.Connector.Account))
}

// ConnectorToken decrypts a connector's token into out. A removed connector has none.
func (s *Store) ConnectorToken(ctx context.Context, ref string, out any) error {
	kind, account, err := parseRef(ref)
	if err != nil {
		return err
	}
	c := table.Connector
	var sealed string
	err = queryRow(ctx, s.db, c.SELECT(c.SealedToken).WHERE(isConnector(kind, account))).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) || err == nil && sealed == "" {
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
	c := table.Connector
	var sealed string
	if err := queryRow(ctx, s.db, c.SELECT(c.SealedToken).WHERE(isConnector(kind, account))).Scan(&sealed); err != nil || sealed == "" {
		return false, err
	}
	stored, err := s.box.Open("connector:"+ConnectorRef(kind, account), sealed)
	if err != nil || !bytes.Equal(stored, token) {
		return false, err
	}
	n, err := exec(ctx, s.db, c.UPDATE(c.Status, c.UpdatedAt).SET(ConnectorRevoked, time.Now()).
		WHERE(isConnector(kind, account).AND(c.SealedToken.EQ(pg.String(sealed))).AND(c.Status.EQ(pg.String(ConnectorActive)))))
	return n > 0, err
}

// MarkConnector records a verification result: active and verified now, or revoked.
// A removed connector stays removed until it is added again.
func (s *Store) MarkConnector(ctx context.Context, ref, status string) error {
	kind, account, err := parseRef(ref)
	if err != nil {
		return err
	}
	c := table.Connector
	now := time.Now()
	set := c.UPDATE(c.Status, c.UpdatedAt).SET(status, now)
	if status == ConnectorActive {
		set = c.UPDATE(c.Status, c.UpdatedAt, c.VerifiedAt).SET(status, now, now)
	}
	n, err := exec(ctx, s.db, set.WHERE(isConnector(kind, account).AND(c.Status.NOT_EQ(pg.String(ConnectorRemoved)))))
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
	t, sub, n := table.Connector, table.Subscription, table.Notice
	id := pg.Int64(c.ID)
	var used bool
	if err := queryRow(ctx, tx, pg.SELECT(pg.EXISTS(sub.SELECT(sub.ID).WHERE(sub.ConnectorID.EQ(id))).
		OR(pg.EXISTS(n.SELECT(n.ID).WHERE(n.ConnectorID.EQ(id)))))).Scan(&used); err != nil {
		return false, err
	}
	if used {
		_, err = exec(ctx, tx, t.UPDATE(t.Status, t.SealedToken, t.UpdatedAt).SET(ConnectorRemoved, "", time.Now()).WHERE(t.ID.EQ(id)))
	} else {
		_, err = exec(ctx, tx, t.DELETE().WHERE(t.ID.EQ(id)))
	}
	if err != nil {
		return false, err
	}
	return !used, tx.Commit()
}
