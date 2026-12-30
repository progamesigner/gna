package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/progamesigner/gna/internal/subscription"
)

// SubscriptionRecord is one subscription row, with its connector's ref and account.
type SubscriptionRecord struct {
	ID           int64
	Identity     string
	Slug         string
	ConnectorID  int64
	ConnectorRef string
	Account      string
	Source       string
	Spec         json.RawMessage
	SpecVersion  int
	RouteConfig  json.RawMessage
	Status       string
	ManagedBy    string
	// SourceRef is the record's address in the system that manages it; empty for none.
	SourceRef string
	// Version is the optimistic lock: an update must name the version it read.
	Version    int
	ArchivedAt time.Time
	// TrackedSince is the first sync whose outages are on record; zero before one.
	TrackedSince time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

const (
	ManagedByCLI  = "cli"
	ManagedByMCP  = "mcp"
	ManagedBySync = "sync"
)

// Subscription validates the record for a source whose spec holds filterKey and
// returns what the detector runs.
func (r SubscriptionRecord) Subscription(filterKey string) (subscription.Subscription, error) {
	filter, err := subscription.DecodeSpec(r.Spec, r.SpecVersion, filterKey)
	if err != nil {
		return subscription.Subscription{}, err
	}
	route, err := subscription.DecodeRoute(r.RouteConfig)
	if err != nil {
		return subscription.Subscription{}, err
	}
	hash, err := subscription.SpecHash(r.Source, r.ConnectorID, r.Spec, r.SpecVersion)
	if err != nil {
		return subscription.Subscription{}, err
	}
	return subscription.Subscription{ID: r.ID, Identity: r.Identity, Slug: r.Slug, Source: r.Source,
		ConnectorID: r.ConnectorID, Account: r.Account, Filter: filter, Trigger: route.Trigger, SpecHash: hash, Version: r.Version}, nil
}

func nullText(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// CreateSubscription inserts r as version 1. The database refuses a connector of
// another identity and a slug already used by an unarchived subscription of r.Identity.
func (s *Store) CreateSubscription(ctx context.Context, r SubscriptionRecord) (SubscriptionRecord, error) {
	if _, err := s.SubscriptionBySlug(ctx, r.Identity, r.Slug); err == nil {
		return SubscriptionRecord{}, fmt.Errorf("subscription %s:%s already exists", r.Identity, r.Slug)
	} else if !errors.Is(err, ErrNotFound) {
		return SubscriptionRecord{}, err
	}
	now := time.Now()
	var id int64
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO subscription (identity, slug, connector_id, source, spec, spec_version, route_config, status,
			managed_by, source_ref, version, archived_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 1, NULL, $11, $11) RETURNING id`,
		r.Identity, r.Slug, r.ConnectorID, r.Source, string(r.Spec), r.SpecVersion, string(r.RouteConfig), r.Status,
		r.ManagedBy, nullText(r.SourceRef), now).Scan(&id)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	return s.SubscriptionByID(ctx, id)
}

const subscriptionColumns = `s.id, s.identity, s.slug, s.connector_id, c.kind, c.account, s.source, s.spec, s.spec_version,
	s.route_config, s.status, s.managed_by, COALESCE(s.source_ref, ''), s.version, s.archived_at, s.created_at, s.updated_at, s.tracked_since`

func (s *Store) subscriptions(ctx context.Context, db querier, where string, args ...any) ([]SubscriptionRecord, error) {
	rows, err := db.QueryContext(ctx, `SELECT `+subscriptionColumns+`
		FROM subscription s JOIN connector c ON c.id = s.connector_id WHERE `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SubscriptionRecord
	for rows.Next() {
		var r SubscriptionRecord
		var kind string
		var spec, route jsonText
		var archived, tracked sql.NullTime
		if err := rows.Scan(&r.ID, &r.Identity, &r.Slug, &r.ConnectorID, &kind, &r.Account, &r.Source, &spec, &r.SpecVersion,
			&route, &r.Status, &r.ManagedBy, &r.SourceRef, &r.Version, &archived, &r.CreatedAt, &r.UpdatedAt, &tracked); err != nil {
			return nil, err
		}
		r.ConnectorRef = ConnectorRef(kind, r.Account)
		r.Spec, r.RouteConfig = json.RawMessage(spec), json.RawMessage(route)
		r.ArchivedAt, r.TrackedSince = archived.Time, tracked.Time
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) one(ctx context.Context, where string, args ...any) (SubscriptionRecord, error) {
	all, err := s.subscriptions(ctx, s.db, where, args...)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	if len(all) == 0 {
		return SubscriptionRecord{}, ErrNotFound
	}
	return all[0], nil
}

func (s *Store) SubscriptionByID(ctx context.Context, id int64) (SubscriptionRecord, error) {
	return s.one(ctx, `s.id = $1`, id)
}

// SubscriptionBySlug returns identity's unarchived subscription named slug.
func (s *Store) SubscriptionBySlug(ctx context.Context, identity, slug string) (SubscriptionRecord, error) {
	return s.one(ctx, `s.identity = $1 AND s.slug = $2 AND s.status <> 'archived'`, identity, slug)
}

// Subscriptions lists subscriptions in the given statuses (all when none), by identity and slug.
func (s *Store) Subscriptions(ctx context.Context, identity string, statuses ...string) ([]SubscriptionRecord, error) {
	return s.subscriptions(ctx, s.db, `($1 = '' OR s.identity = $1)
		AND (COALESCE(cardinality($2::text[]), 0) = 0 OR s.status = ANY($2))
		ORDER BY s.identity, s.slug, s.id`, identity, statuses)
}

// UpdateSubscription writes r's connector, spec, route and status if the row is still
// at r.Version, and bumps the version. Leaving or entering active clears the cursor in
// the same transaction, so a start takes a fresh baseline. An archived subscription is
// final, and its events that were not sent yet are cancelled: they go back to shadow.
func (s *Store) UpdateSubscription(ctx context.Context, r SubscriptionRecord) (SubscriptionRecord, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()
	var was string
	err = tx.QueryRowContext(ctx, `SELECT status FROM subscription WHERE id = $1`, r.ID).Scan(&was)
	if errors.Is(err, sql.ErrNoRows) {
		return SubscriptionRecord{}, ErrNotFound
	}
	if err != nil {
		return SubscriptionRecord{}, err
	}
	now := time.Now()
	var archived any
	if r.Status == subscription.StatusArchived {
		archived = now
	}
	n, err := exec(ctx, tx, `
		UPDATE subscription SET connector_id = $1, spec = $2, spec_version = $3, route_config = $4, status = $5,
			archived_at = $6, version = version + 1, updated_at = $7
		WHERE id = $8 AND version = $9 AND status <> 'archived'`,
		r.ConnectorID, string(r.Spec), r.SpecVersion, string(r.RouteConfig), r.Status, archived, now, r.ID, r.Version)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	if n == 0 {
		return SubscriptionRecord{}, ErrConflict
	}
	if r.Status == subscription.StatusArchived {
		if _, err := exec(ctx, tx, `UPDATE event SET next_attempt_at = NULL, status = $1, last_error = $2, updated_at = $3 WHERE subscription_id = $4 AND status = $5`,
			StatusShadow, "cancelled: the subscription was archived", now, r.ID, StatusPending); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if r.Status != subscription.StatusActive {
		if err := s.stopWatching(ctx, tx, r.ID, r.Status, now); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if r.Status != subscription.StatusActive || was != subscription.StatusActive {
		if _, err := exec(ctx, tx, `DELETE FROM subscription_cursor WHERE subscription_id = $1`, r.ID); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return SubscriptionRecord{}, err
	}
	return s.SubscriptionByID(ctx, r.ID)
}
