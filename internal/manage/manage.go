// Package manage creates and changes subscriptions for every front end (the CLI, the MCP
// server) with one set of checks: the connector must belong to the subscription's
// identity, the spec must suit its source, and a change must name the version it read.
package manage

import (
	"context"
	"errors"
	"fmt"

	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

type Service struct {
	Store   *store.Store
	Sources map[string]source.Source
}

// Fields describe what a subscription watches and where its events go. On an update,
// an empty field stays as it is.
type Fields struct {
	Account string
	// Filter is the source's filter value, e.g. a Gmail label id.
	Filter  string
	Trigger string
}

func (s *Service) source(name string) (source.Source, error) {
	src, ok := s.Sources[name]
	if !ok {
		keys := map[string]string{}
		for n, src := range s.Sources {
			keys[n] = src.FilterKey()
		}
		_, err := subscription.FilterKey(keys, name)
		return nil, err
	}
	return src, nil
}

// Connector finds the connector that identity reads account through for a source.
func (s *Service) Connector(ctx context.Context, identity, sourceName, account string) (store.Connector, error) {
	src, err := s.source(sourceName)
	if err != nil {
		return store.Connector{}, err
	}
	c, err := s.Store.Connector(ctx, store.ConnectorRef(src.Connector(), account))
	if errors.Is(err, store.ErrNotFound) {
		return c, fmt.Errorf("no %s connector for %s; run `gna connector add %s` first", src.Connector(), account, src.Connector())
	}
	if err == nil && c.Identity != identity {
		return c, fmt.Errorf("connector %s belongs to identity %s, not %s", c.Ref(), c.Identity, identity)
	}
	return c, err
}

// apply sets the record's connector, spec and route from f. A new record needs all of them.
func (s *Service) apply(ctx context.Context, r *store.SubscriptionRecord, f Fields, all bool) error {
	src, err := s.source(r.Source)
	if err != nil {
		return err
	}
	if all || f.Account != "" {
		if f.Account == "" {
			return errors.New("account is required")
		}
		c, err := s.Connector(ctx, r.Identity, r.Source, f.Account)
		if err != nil {
			return err
		}
		r.ConnectorID = c.ID
	}
	if all || f.Filter != "" {
		if f.Filter == "" {
			return fmt.Errorf("%s is required", src.FilterKey())
		}
		if r.Spec, err = subscription.EncodeSpec(src.FilterKey(), f.Filter); err != nil {
			return err
		}
		r.SpecVersion = subscription.SpecVersion
	}
	if all || f.Trigger != "" {
		if r.RouteConfig, err = subscription.EncodeRoute(f.Trigger); err != nil {
			return err
		}
	}
	return nil
}

// Create stores a new subscription, active unless disabled is set.
func (s *Service) Create(ctx context.Context, identity, slug, sourceName string, f Fields, disabled bool, managedBy string) (store.SubscriptionRecord, error) {
	if err := subscription.ValidateIdentity(identity); err != nil {
		return store.SubscriptionRecord{}, fmt.Errorf("identity: %w", err)
	}
	if err := subscription.ValidateSlug(slug); err != nil {
		return store.SubscriptionRecord{}, fmt.Errorf("slug %w", err)
	}
	r := store.SubscriptionRecord{Identity: identity, Slug: slug, Source: sourceName,
		Status: subscription.StatusActive, ManagedBy: managedBy}
	if disabled {
		r.Status = subscription.StatusDisabled
	}
	if err := s.apply(ctx, &r, f, true); err != nil {
		return store.SubscriptionRecord{}, err
	}
	return s.Store.CreateSubscription(ctx, r)
}

// Get reads identity's unarchived subscription named slug. With ifVersion set, it
// fails unless the subscription is still at that version.
func (s *Service) Get(ctx context.Context, identity, slug string, ifVersion int) (store.SubscriptionRecord, error) {
	r, err := s.Store.SubscriptionBySlug(ctx, identity, slug)
	if errors.Is(err, store.ErrNotFound) {
		return r, fmt.Errorf("no subscription %s:%s: %w", identity, slug, err)
	}
	if err == nil && ifVersion != 0 && r.Version != ifVersion {
		return r, fmt.Errorf("%s:%s is at version %d, not %d: %w", identity, slug, r.Version, ifVersion, store.ErrConflict)
	}
	return r, err
}

// Update changes the fields that are set and bumps the version.
func (s *Service) Update(ctx context.Context, identity, slug string, ifVersion int, f Fields) (store.SubscriptionRecord, error) {
	r, err := s.Get(ctx, identity, slug, ifVersion)
	if err != nil {
		return r, err
	}
	if err := s.apply(ctx, &r, f, false); err != nil {
		return r, err
	}
	return s.Store.UpdateSubscription(ctx, r)
}

// SetStatus makes the subscription active, disabled or archived. Archiving is final.
func (s *Service) SetStatus(ctx context.Context, identity, slug string, ifVersion int, status string) (store.SubscriptionRecord, error) {
	switch status {
	case subscription.StatusActive, subscription.StatusDisabled, subscription.StatusArchived:
	default:
		return store.SubscriptionRecord{}, fmt.Errorf("status must be active, disabled or archived, not %q", status)
	}
	r, err := s.Get(ctx, identity, slug, ifVersion)
	if err != nil {
		return r, err
	}
	r.Status = status
	return s.Store.UpdateSubscription(ctx, r)
}
