// Package mcpserver lets agents read and change Gná's subscriptions over MCP, behind
// Huginn's scoped MCP proxy. Every tool takes the identity it acts for; Huginn injects
// or binds it so the agent cannot choose it, and each bearer token may name only the
// identities it was granted. Nothing of one identity is reachable through another.
package mcpserver

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/progamesigner/gna/internal/manage"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Grant lets one bearer token act for the listed identities; "*" means any identity.
type Grant struct {
	Token      string   `json:"token"`
	Identities []string `json:"identities"`
}

// LoadTokens reads {"tokens": [{"token": "…", "identities": ["personal"]}]}.
func LoadTokens(path string) ([]Grant, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var file struct {
		Tokens []Grant `json:"tokens"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&file); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(file.Tokens) == 0 {
		return nil, fmt.Errorf("%s: no tokens", path)
	}
	seen := map[string]bool{}
	for i, g := range file.Tokens {
		if len(g.Token) < 32 {
			return nil, fmt.Errorf("%s: token %d is shorter than 32 characters", path, i+1)
		}
		if seen[g.Token] {
			return nil, fmt.Errorf("%s: token %d appears twice", path, i+1)
		}
		seen[g.Token] = true
		if len(g.Identities) == 0 {
			return nil, fmt.Errorf("%s: token %d grants no identity", path, i+1)
		}
		for _, id := range g.Identities {
			if id == "*" {
				continue
			}
			if err := subscription.ValidateIdentity(id); err != nil {
				return nil, fmt.Errorf("%s: token %d: %w", path, i+1, err)
			}
		}
	}
	return file.Tokens, nil
}

type Server struct {
	Manage *manage.Service
	Grants []Grant
	Log    *slog.Logger
}

const instructions = `Gná watches accounts (e.g. Gmail) and reports new items to Huginn triggers.
Every tool acts for one identity and sees only that identity's connectors, subscriptions,
events and notices. To subscribe: list_connectors for an account, discover_source for its
filter values (Gmail label ids), then create_subscription. Changes need the version you
read; on a conflict, read the subscription again. Archiving is final.`

// Handler serves MCP at /mcp, behind the bearer tokens, and a liveness probe at /healthz.
func (s *Server) Handler() http.Handler {
	srv := mcp.NewServer(&mcp.Implementation{Name: "gna"}, &mcp.ServerOptions{Instructions: instructions, Logger: s.Log})
	s.addTools(srv)
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, Logger: s.Log})
	mux := http.NewServeMux()
	mux.Handle("/mcp", auth.RequireBearerToken(s.verify, &auth.RequireBearerTokenOptions{AllowMissingExpiration: true})(h))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	return mux
}

func (s *Server) verify(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
	for _, g := range s.Grants {
		if subtle.ConstantTimeCompare([]byte(token), []byte(g.Token)) == 1 {
			return &auth.TokenInfo{Extra: map[string]any{"identities": g.Identities}}, nil
		}
	}
	return nil, auth.ErrInvalidToken
}

// ErrNotGranted means the token may not act for the identity a call names.
var ErrNotGranted = errors.New("identity not granted to this token")

func (s *Server) authorize(req *mcp.CallToolRequest, identity string) error {
	if err := subscription.ValidateIdentity(identity); err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	var granted []string
	if req.Extra != nil && req.Extra.TokenInfo != nil {
		granted, _ = req.Extra.TokenInfo.Extra["identities"].([]string)
	}
	if slices.Contains(granted, "*") || slices.Contains(granted, identity) {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrNotGranted, identity)
}

// tool registers a handler that runs only for an identity the caller's token holds.
func tool[In interface{ scope() string }, Out any](srv *mcp.Server, s *Server, t *mcp.Tool, f func(context.Context, In) (Out, error)) {
	mcp.AddTool(srv, t, func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		var zero Out
		if err := s.authorize(req, in.scope()); err != nil {
			return nil, zero, err
		}
		out, err := f(ctx, in)
		if err != nil {
			s.Log.Info("mcp tool failed", "tool", t.Name, "identity", in.scope(), "error", err)
		}
		return nil, out, err
	})
}

type SourceInfo struct {
	Name        string   `json:"name"`
	Connector   string   `json:"connector" jsonschema:"the connector kind accounts are read through"`
	FilterKey   string   `json:"filter_key" jsonschema:"what the filter value means, e.g. label"`
	Scopes      []string `json:"scopes"`
	CanDiscover bool     `json:"can_discover" jsonschema:"discover_source lists filter values"`
}

type Connector struct {
	Ref        string    `json:"ref" jsonschema:"kind:account"`
	Kind       string    `json:"kind"`
	Account    string    `json:"account"`
	Status     string    `json:"status" jsonschema:"active, revoked or removed"`
	Scopes     []string  `json:"scopes"`
	VerifiedAt time.Time `json:"verified_at"`
}

type Subscription struct {
	Identity   string     `json:"identity"`
	Slug       string     `json:"slug"`
	Status     string     `json:"status" jsonschema:"active, disabled or archived"`
	Version    int        `json:"version" jsonschema:"pass it back to change the subscription"`
	Source     string     `json:"source"`
	Connector  string     `json:"connector"`
	Account    string     `json:"account"`
	FilterKey  string     `json:"filter_key"`
	Filter     string     `json:"filter"`
	Trigger    string     `json:"trigger"`
	ManagedBy  string     `json:"managed_by" jsonschema:"cli, mcp or sync"`
	CreatedAt  time.Time  `json:"created_at"`
	UpdatedAt  time.Time  `json:"updated_at"`
	ArchivedAt *time.Time `json:"archived_at,omitempty"`
}

type Event struct {
	ID           int64     `json:"id"`
	Subscription string    `json:"subscription"`
	Status       string    `json:"status" jsonschema:"shadow, pending or delivered"`
	Trigger      string    `json:"trigger"`
	Account      string    `json:"account"`
	ObjectID     string    `json:"object_id"`
	ItemIDs      []string  `json:"item_ids"`
	Position     string    `json:"position"`
	Attempts     int       `json:"attempts"`
	LastError    string    `json:"last_error,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type Notice struct {
	Kind    string    `json:"kind"`
	Subject string    `json:"subject"`
	Detail  string    `json:"detail"`
	At      time.Time `json:"at"`
}

func (s *Server) subscriptionOf(r store.SubscriptionRecord) Subscription {
	out := Subscription{Identity: r.Identity, Slug: r.Slug, Status: r.Status, Version: r.Version, Source: r.Source,
		Connector: r.ConnectorRef, Account: r.Account, ManagedBy: r.ManagedBy, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt}
	if src, ok := s.Manage.Sources[r.Source]; ok {
		out.FilterKey = src.FilterKey()
		out.Filter, _ = subscription.DecodeSpec(r.Spec, r.SpecVersion, src.FilterKey())
	}
	if route, err := subscription.DecodeRoute(r.RouteConfig); err == nil {
		out.Trigger = route.Trigger
	}
	if !r.ArchivedAt.IsZero() {
		at := r.ArchivedAt
		out.ArchivedAt = &at
	}
	return out
}

type (
	ListSourcesIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
	}
	ListConnectorsIn = ListSourcesIn
	ListNoticesIn    struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Limit    int    `json:"limit,omitempty" jsonschema:"at most this many, newest first; default 20, at most 200"`
	}
	DiscoverIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Source   string `json:"source" jsonschema:"a source name from list_sources, e.g. gmail"`
		Account  string `json:"account" jsonschema:"an account from list_connectors"`
	}
	ListSubscriptionsIn struct {
		Identity        string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		IncludeArchived bool   `json:"include_archived,omitempty"`
	}
	GetSubscriptionIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Slug     string `json:"slug"`
	}
	CreateSubscriptionIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Slug     string `json:"slug" jsonschema:"a name for it within the identity: a-z, 0-9, _ and -, at most 64"`
		Source   string `json:"source,omitempty" jsonschema:"what to watch; default gmail"`
		Account  string `json:"account" jsonschema:"the account to read, from list_connectors"`
		Filter   string `json:"filter" jsonschema:"the filter value, from discover_source (a Gmail label id)"`
		Trigger  string `json:"trigger" jsonschema:"the Huginn trigger its events go to"`
		Disabled bool   `json:"disabled,omitempty" jsonschema:"store it without running it"`
	}
	UpdateSubscriptionIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Slug     string `json:"slug"`
		Version  int    `json:"version" jsonschema:"the version you read; the change fails if it moved on"`
		Account  string `json:"account,omitempty" jsonschema:"a new account; omit to keep"`
		Filter   string `json:"filter,omitempty" jsonschema:"a new filter value; omit to keep"`
		Trigger  string `json:"trigger,omitempty" jsonschema:"a new trigger; omit to keep"`
	}
	SetStatusIn struct {
		Identity string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Slug     string `json:"slug"`
		Version  int    `json:"version" jsonschema:"the version you read; the change fails if it moved on"`
		Status   string `json:"status" jsonschema:"active, disabled, or archived (final: keeps events, frees the slug)"`
	}
	ListEventsIn struct {
		Identity     string `json:"identity" jsonschema:"the identity to act for; set by the proxy"`
		Subscription string `json:"subscription,omitempty" jsonschema:"only this slug"`
		Status       string `json:"status,omitempty" jsonschema:"only shadow, pending or delivered"`
		Limit        int    `json:"limit,omitempty" jsonschema:"at most this many, newest first; default 20, at most 200"`
	}
)

func (in ListSourcesIn) scope() string        { return in.Identity }
func (in ListNoticesIn) scope() string        { return in.Identity }
func (in DiscoverIn) scope() string           { return in.Identity }
func (in ListSubscriptionsIn) scope() string  { return in.Identity }
func (in GetSubscriptionIn) scope() string    { return in.Identity }
func (in CreateSubscriptionIn) scope() string { return in.Identity }
func (in UpdateSubscriptionIn) scope() string { return in.Identity }
func (in SetStatusIn) scope() string          { return in.Identity }
func (in ListEventsIn) scope() string         { return in.Identity }

func limit(n int) (int, error) {
	switch {
	case n == 0:
		return 20, nil
	case n < 0 || n > 200:
		return 0, errors.New("limit must be between 1 and 200")
	}
	return n, nil
}

func checkVersion(v int) error {
	if v < 1 {
		return errors.New("version is required: read the subscription first")
	}
	return nil
}

func (s *Server) addTools(srv *mcp.Server) {
	db := s.Manage.Store
	ro := &mcp.ToolAnnotations{ReadOnlyHint: true}

	tool(srv, s, &mcp.Tool{Name: "list_sources", Description: "Kinds of system Gná can watch, and what their filter means.", Annotations: ro},
		func(ctx context.Context, in ListSourcesIn) (struct {
			Sources []SourceInfo `json:"sources"`
		}, error) {
			var out struct {
				Sources []SourceInfo `json:"sources"`
			}
			for _, name := range slices.Sorted(maps.Keys(s.Manage.Sources)) {
				src := s.Manage.Sources[name]
				_, can := src.(source.Discoverer)
				out.Sources = append(out.Sources, SourceInfo{Name: name, Connector: src.Connector(), FilterKey: src.FilterKey(),
					Scopes: src.Scopes(), CanDiscover: can})
			}
			return out, nil
		})

	tool(srv, s, &mcp.Tool{Name: "list_connectors", Description: "The identity's authorized accounts. Tokens are never shown.", Annotations: ro},
		func(ctx context.Context, in ListConnectorsIn) (struct {
			Connectors []Connector `json:"connectors"`
		}, error) {
			var out struct {
				Connectors []Connector `json:"connectors"`
			}
			all, err := db.Connectors(ctx)
			for _, c := range all {
				if c.Identity == in.Identity {
					out.Connectors = append(out.Connectors, Connector{Ref: c.Ref(), Kind: c.Kind, Account: c.Account,
						Status: c.Status, Scopes: c.Scopes, VerifiedAt: c.VerifiedAt})
				}
			}
			return out, err
		})

	tool(srv, s, &mcp.Tool{Name: "discover_source", Description: "Filter values an account offers for a source, e.g. Gmail labels.", Annotations: ro},
		func(ctx context.Context, in DiscoverIn) (struct {
			FilterKey string          `json:"filter_key"`
			Options   []source.Option `json:"options"`
		}, error) {
			var out struct {
				FilterKey string          `json:"filter_key"`
				Options   []source.Option `json:"options"`
			}
			c, err := s.Manage.Connector(ctx, in.Identity, in.Source, in.Account)
			if err != nil {
				return out, err
			}
			if c.Status != store.ConnectorActive {
				return out, fmt.Errorf("connector %s is %s", c.Ref(), c.Status)
			}
			src := s.Manage.Sources[in.Source]
			d, ok := src.(source.Discoverer)
			if !ok {
				return out, fmt.Errorf("source %s cannot list its filter values", in.Source)
			}
			out.FilterKey = src.FilterKey()
			out.Options, err = d.Discover(ctx, c.Account)
			return out, err
		})

	type subscriptions struct {
		Subscriptions []Subscription `json:"subscriptions"`
	}
	tool(srv, s, &mcp.Tool{Name: "list_subscriptions", Description: "The identity's subscriptions, without archived ones unless asked.", Annotations: ro},
		func(ctx context.Context, in ListSubscriptionsIn) (subscriptions, error) {
			statuses := []string{subscription.StatusActive, subscription.StatusDisabled}
			if in.IncludeArchived {
				statuses = append(statuses, subscription.StatusArchived)
			}
			records, err := db.Subscriptions(ctx, in.Identity, statuses...)
			out := subscriptions{Subscriptions: []Subscription{}}
			for _, r := range records {
				out.Subscriptions = append(out.Subscriptions, s.subscriptionOf(r))
			}
			return out, err
		})

	tool(srv, s, &mcp.Tool{Name: "get_subscription", Description: "One unarchived subscription, with the version to change it by.", Annotations: ro},
		func(ctx context.Context, in GetSubscriptionIn) (Subscription, error) {
			r, err := s.Manage.Get(ctx, in.Identity, in.Slug, 0)
			return s.subscriptionOf(r), err
		})

	tool(srv, s, &mcp.Tool{Name: "create_subscription", Description: "Watch an account's filter and send new items to a Huginn trigger."},
		func(ctx context.Context, in CreateSubscriptionIn) (Subscription, error) {
			if in.Source == "" {
				in.Source = "gmail"
			}
			r, err := s.Manage.Create(ctx, in.Identity, in.Slug, in.Source,
				manage.Fields{Account: in.Account, Filter: in.Filter, Trigger: in.Trigger}, in.Disabled, store.ManagedByMCP)
			return s.subscriptionOf(r), err
		})

	tool(srv, s, &mcp.Tool{Name: "update_subscription", Description: "Change a subscription's account, filter or trigger. A new filter or account takes a fresh baseline."},
		func(ctx context.Context, in UpdateSubscriptionIn) (Subscription, error) {
			if err := checkVersion(in.Version); err != nil {
				return Subscription{}, err
			}
			r, err := s.Manage.Update(ctx, in.Identity, in.Slug, in.Version,
				manage.Fields{Account: in.Account, Filter: in.Filter, Trigger: in.Trigger})
			return s.subscriptionOf(r), err
		})

	tool(srv, s, &mcp.Tool{Name: "set_subscription_status", Description: "Enable, disable or archive a subscription.",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: ptr(true)}},
		func(ctx context.Context, in SetStatusIn) (Subscription, error) {
			if err := checkVersion(in.Version); err != nil {
				return Subscription{}, err
			}
			r, err := s.Manage.SetStatus(ctx, in.Identity, in.Slug, in.Version, in.Status)
			return s.subscriptionOf(r), err
		})

	tool(srv, s, &mcp.Tool{Name: "list_events", Description: "Recent events the identity's subscriptions recorded, newest first.", Annotations: ro},
		func(ctx context.Context, in ListEventsIn) (struct {
			Events []Event `json:"events"`
		}, error) {
			out := struct {
				Events []Event `json:"events"`
			}{Events: []Event{}}
			n, err := limit(in.Limit)
			if err != nil {
				return out, err
			}
			events, err := db.RecentEvents(ctx, store.EventFilter{Identity: in.Identity, Slug: in.Subscription, Status: in.Status}, n)
			for _, e := range events {
				out.Events = append(out.Events, Event{ID: e.ID, Subscription: e.Subscription, Status: e.Status, Trigger: e.Trigger,
					Account: e.Account, ObjectID: e.ObjectID, ItemIDs: e.ItemIDs, Position: e.Position, Attempts: e.Attempts,
					LastError: e.LastError, CreatedAt: e.CreatedAt})
			}
			return out, err
		})

	tool(srv, s, &mcp.Tool{Name: "list_notices", Description: "Recent notices: paused subscriptions, expired cursors, revoked connectors.", Annotations: ro},
		func(ctx context.Context, in ListNoticesIn) (struct {
			Notices []Notice `json:"notices"`
		}, error) {
			out := struct {
				Notices []Notice `json:"notices"`
			}{Notices: []Notice{}}
			n, err := limit(in.Limit)
			if err != nil {
				return out, err
			}
			notices, err := db.RecentNotices(ctx, in.Identity, n)
			for _, x := range notices {
				out.Notices = append(out.Notices, Notice{Kind: x.Kind, Subject: x.Subject, Detail: x.Detail, At: x.At})
			}
			return out, err
		})
}

func ptr[T any](v T) *T { return &v }
