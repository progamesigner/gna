package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/progamesigner/gna/internal/db/gna/public/table"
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

// CreateSubscription inserts r as version 1. The database refuses a connector of
// another identity and a slug already used by an unarchived subscription of r.Identity.
func (s *Store) CreateSubscription(ctx context.Context, r SubscriptionRecord) (SubscriptionRecord, error) {
	if _, err := s.SubscriptionBySlug(ctx, r.Identity, r.Slug); err == nil {
		return SubscriptionRecord{}, fmt.Errorf("subscription %s:%s already exists", r.Identity, r.Slug)
	} else if !errors.Is(err, ErrNotFound) {
		return SubscriptionRecord{}, err
	}
	now := time.Now()
	t := table.Subscription
	var id int64
	err := queryRow(ctx, s.db, t.INSERT(t.Identity, t.Slug, t.ConnectorID, t.Source, t.Spec, t.SpecVersion, t.RouteConfig, t.Status,
		t.ManagedBy, t.SourceRef, t.CreatedAt, t.UpdatedAt).
		VALUES(r.Identity, r.Slug, r.ConnectorID, r.Source, string(r.Spec), r.SpecVersion, string(r.RouteConfig), r.Status,
			r.ManagedBy, null(r.SourceRef), now, now).RETURNING(t.ID)).Scan(&id)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	return s.SubscriptionByID(ctx, id)
}

// ofIdentity matches the subscriptions of one identity, or all when it is empty.
func ofIdentity(identity string) pg.BoolExpression {
	if identity == "" {
		return pg.Bool(true)
	}
	return table.Subscription.Identity.EQ(pg.String(identity))
}

func notArchived() pg.BoolExpression {
	return table.Subscription.Status.NOT_EQ(pg.String(subscription.StatusArchived))
}

func subscriptions(ctx context.Context, db querier, where pg.BoolExpression) ([]SubscriptionRecord, error) {
	s, c := table.Subscription, table.Connector
	return query(ctx, db, scanSubscription, pg.SELECT(s.ID, s.Identity, s.Slug, s.ConnectorID, c.Kind, c.Account, s.Source, s.Spec, s.SpecVersion,
		s.RouteConfig, s.Status, s.ManagedBy, pg.COALESCE(s.SourceRef, pg.String("")), s.Version, s.ArchivedAt, s.UpdatedAt, s.TrackedSince).
		FROM(s.INNER_JOIN(c, c.ID.EQ(s.ConnectorID))).WHERE(where).ORDER_BY(s.Identity, s.Slug, s.ID))
}

func scanSubscription(row row) (SubscriptionRecord, error) {
	var r SubscriptionRecord
	var kind string
	var spec, route jsonText
	var archived, tracked sql.NullTime
	err := row.Scan(&r.ID, &r.Identity, &r.Slug, &r.ConnectorID, &kind, &r.Account, &r.Source, &spec, &r.SpecVersion,
		&route, &r.Status, &r.ManagedBy, &r.SourceRef, &r.Version, &archived, &r.UpdatedAt, &tracked)
	r.ConnectorRef = ConnectorRef(kind, r.Account)
	r.Spec, r.RouteConfig = json.RawMessage(spec), json.RawMessage(route)
	r.ArchivedAt, r.TrackedSince = archived.Time, tracked.Time
	return r, err
}

func (s *Store) one(ctx context.Context, where pg.BoolExpression) (SubscriptionRecord, error) {
	all, err := subscriptions(ctx, s.db, where)
	if err != nil {
		return SubscriptionRecord{}, err
	}
	if len(all) == 0 {
		return SubscriptionRecord{}, ErrNotFound
	}
	return all[0], nil
}

func (s *Store) SubscriptionByID(ctx context.Context, id int64) (SubscriptionRecord, error) {
	return s.one(ctx, table.Subscription.ID.EQ(pg.Int64(id)))
}

// SubscriptionBySlug returns identity's unarchived subscription named slug.
func (s *Store) SubscriptionBySlug(ctx context.Context, identity, slug string) (SubscriptionRecord, error) {
	t := table.Subscription
	return s.one(ctx, t.Identity.EQ(pg.String(identity)).AND(t.Slug.EQ(pg.String(slug))).AND(notArchived()))
}

// Subscriptions lists subscriptions in the given statuses (all when none), by identity and slug.
func (s *Store) Subscriptions(ctx context.Context, identity string, statuses ...string) ([]SubscriptionRecord, error) {
	where := ofIdentity(identity)
	if len(statuses) > 0 {
		var in []pg.Expression
		for _, status := range statuses {
			in = append(in, pg.String(status))
		}
		where = where.AND(table.Subscription.Status.IN(in...))
	}
	return subscriptions(ctx, s.db, where)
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
	t, e, c := table.Subscription, table.Event, table.SubscriptionCursor
	id := pg.Int64(r.ID)
	var was string
	err = queryRow(ctx, tx, t.SELECT(t.Status).WHERE(t.ID.EQ(id))).Scan(&was)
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
	n, err := exec(ctx, tx, t.UPDATE(t.ConnectorID, t.Spec, t.SpecVersion, t.RouteConfig, t.Status, t.ArchivedAt, t.Version, t.UpdatedAt).
		SET(r.ConnectorID, string(r.Spec), r.SpecVersion, string(r.RouteConfig), r.Status, archived, t.Version.ADD(pg.Int(1)), now).
		WHERE(t.ID.EQ(id).AND(t.Version.EQ(pg.Int(int64(r.Version)))).AND(notArchived())))
	if err != nil {
		return SubscriptionRecord{}, err
	}
	if n == 0 {
		return SubscriptionRecord{}, ErrConflict
	}
	if r.Status == subscription.StatusArchived {
		if _, err := exec(ctx, tx, e.UPDATE(e.NextAttemptAt, e.Status, e.LastError, e.UpdatedAt).
			SET(nil, StatusShadow, "cancelled: the subscription was archived", now).
			WHERE(e.SubscriptionID.EQ(id).AND(e.Status.EQ(pg.String(StatusPending))))); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if r.Status != subscription.StatusActive {
		if err := s.stopWatching(ctx, tx, r.ID, r.Status, now); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if r.Status != subscription.StatusActive || was != subscription.StatusActive {
		if _, err := exec(ctx, tx, c.DELETE().WHERE(c.SubscriptionID.EQ(id))); err != nil {
			return SubscriptionRecord{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return SubscriptionRecord{}, err
	}
	return s.SubscriptionByID(ctx, r.ID)
}
