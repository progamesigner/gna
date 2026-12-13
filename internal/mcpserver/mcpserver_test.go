package mcpserver_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/manage"
	"github.com/progamesigner/gna/internal/mcpserver"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

const (
	personalToken = "personal-token-0123456789abcdef0123456789"
	adminToken    = "admin-token-0123456789abcdef0123456789abc"
)

type bearer struct{ token string }

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return http.DefaultTransport.RoundTrip(r)
}

type env struct {
	t     *testing.T
	db    *store.Store
	gmail *fakegmail.Server
	url   string
}

// newEnv serves the tools over HTTP for a database with one connector per identity.
func newEnv(t *testing.T, dsn string) *env {
	db := storetest.Open(t, dsn)
	g := fakegmail.New(t)
	for identity, account := range map[string]string{"personal": "me@example.com", "company": "work@example.com"} {
		if _, err := db.PutConnector(t.Context(), identity, "google", account, []string{gmail.ScopeMetadata}, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	gm := &gmail.Source{Client: func(string) *gmail.Client { return g.Client() }, Store: db}
	s := &mcpserver.Server{
		Manage: &manage.Service{Store: db, Sources: map[string]source.Source{"gmail": gm}},
		Grants: []mcpserver.Grant{{Token: personalToken, Identities: []string{"personal"}}, {Token: adminToken, Identities: []string{"*"}}},
		Log:    storetest.Quiet,
	}
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return &env{t: t, db: db, gmail: g, url: srv.URL}
}

func (e *env) connect(token string) (*mcp.ClientSession, error) {
	c := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil)
	return c.Connect(e.t.Context(), &mcp.StreamableClientTransport{Endpoint: e.url + "/mcp",
		HTTPClient: &http.Client{Transport: bearer{token}}, MaxRetries: -1}, nil)
}

func (e *env) session(token string) *mcp.ClientSession {
	e.t.Helper()
	cs, err := e.connect(token)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// call runs a tool and decodes its structured result into out; it returns the tool's
// error text, or "" when it succeeded.
func call(t *testing.T, cs *mcp.ClientSession, name string, args map[string]any, out any) string {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if res.IsError {
		var text []string
		for _, c := range res.Content {
			if tc, ok := c.(*mcp.TextContent); ok {
				text = append(text, tc.Text)
			}
		}
		return strings.Join(text, " ")
	}
	if out != nil {
		raw, _ := json.Marshal(res.StructuredContent)
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("%s: %v in %s", name, err, raw)
		}
	}
	return ""
}

func mustFail(t *testing.T, got, want string) {
	t.Helper()
	if got == "" || !strings.Contains(got, want) {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

func TestUnknownTokensAreRefused(t *testing.T) {
	e := newEnv(t, filepath.Join(t.TempDir(), "gna.db"))
	if _, err := e.connect("wrong-token"); err == nil {
		t.Fatal("connected with an unknown token")
	}
	res, err := http.Post(e.url+"/mcp", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", res.StatusCode)
	}
}

// A token reaches only the identities it was granted, and every listing is scoped.
func TestIdentitiesAreIsolated(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		e := newEnv(t, dsn)
		personal := e.session(personalToken)
		admin := e.session(adminToken)
		create := func(cs *mcp.ClientSession, identity, account string) string {
			return call(t, cs, "create_subscription", map[string]any{"identity": identity, "slug": "billing",
				"account": account, "filter": "Label_1", "trigger": "gmail-billing"}, nil)
		}
		for _, tool := range []string{"list_subscriptions", "list_connectors", "list_events", "list_notices", "list_sources"} {
			mustFail(t, call(t, personal, tool, map[string]any{"identity": "company"}, nil), "not granted")
		}
		mustFail(t, create(personal, "company", "work@example.com"), "not granted")
		mustFail(t, call(t, personal, "list_subscriptions", map[string]any{"identity": "*"}, nil), "identity")
		mustFail(t, create(personal, "personal", "work@example.com"), "belongs to identity company")
		if msg := create(personal, "personal", "me@example.com"); msg != "" {
			t.Fatal(msg)
		}
		if msg := create(admin, "company", "work@example.com"); msg != "" {
			t.Fatal(msg)
		}

		var connectors struct {
			Connectors []mcpserver.Connector `json:"connectors"`
		}
		call(t, personal, "list_connectors", map[string]any{"identity": "personal"}, &connectors)
		if len(connectors.Connectors) != 1 || connectors.Connectors[0].Ref != "google:me@example.com" {
			t.Fatalf("connectors = %+v", connectors)
		}
		var subs struct {
			Subscriptions []mcpserver.Subscription `json:"subscriptions"`
		}
		call(t, personal, "list_subscriptions", map[string]any{"identity": "personal"}, &subs)
		if len(subs.Subscriptions) != 1 || subs.Subscriptions[0].Account != "me@example.com" {
			t.Fatalf("subscriptions = %+v", subs)
		}
		mustFail(t, call(t, personal, "discover_source", map[string]any{"identity": "personal", "source": "gmail",
			"account": "work@example.com"}, nil), "belongs to identity company")
	})
}

// The whole agent flow: discover, create, read, change with the version read, archive.
func TestSubscriptionLifecycle(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		e := newEnv(t, dsn)
		cs := e.session(personalToken)
		me := map[string]any{"identity": "personal"}
		with := func(kv ...any) map[string]any {
			m := map[string]any{"identity": "personal"}
			for i := 0; i < len(kv); i += 2 {
				m[kv[i].(string)] = kv[i+1]
			}
			return m
		}

		var sources struct {
			Sources []mcpserver.SourceInfo `json:"sources"`
		}
		call(t, cs, "list_sources", me, &sources)
		if len(sources.Sources) != 1 || sources.Sources[0].FilterKey != "label" || !sources.Sources[0].CanDiscover {
			t.Fatalf("sources = %+v", sources)
		}
		e.gmail.Labels["Label_1"] = "Billing"
		var found struct {
			FilterKey string          `json:"filter_key"`
			Options   []source.Option `json:"options"`
		}
		call(t, cs, "discover_source", with("source", "gmail", "account", "me@example.com"), &found)
		if found.FilterKey != "label" || len(found.Options) != 2 || found.Options[1] != (source.Option{Value: "Label_1", Name: "Billing", Kind: "user"}) {
			t.Fatalf("discover = %+v", found)
		}

		var sub mcpserver.Subscription
		if msg := call(t, cs, "create_subscription", with("slug", "billing", "account", "me@example.com",
			"filter", "Label_1", "trigger", "gmail-billing"), &sub); msg != "" {
			t.Fatal(msg)
		}
		if sub.Version != 1 || sub.ManagedBy != store.ManagedByMCP || sub.Filter != "Label_1" || sub.Trigger != "gmail-billing" || sub.Status != "active" {
			t.Fatalf("created = %+v", sub)
		}
		mustFail(t, call(t, cs, "create_subscription", with("slug", "billing", "account", "me@example.com",
			"filter", "Label_1", "trigger", "gmail-billing"), nil), "already exists")
		mustFail(t, call(t, cs, "create_subscription", with("slug", "x", "account", "me@example.com", "trigger", "t"), nil),
			"filter")
		mustFail(t, call(t, cs, "create_subscription", with("slug", "x", "account", "me@example.com", "filter", "",
			"trigger", "t"), nil), "label is required")

		mustFail(t, call(t, cs, "update_subscription", with("slug", "billing", "filter", "Label_2"), nil), "version")
		mustFail(t, call(t, cs, "update_subscription", with("slug", "billing", "version", 0, "filter", "Label_2"), nil),
			"version is required")
		if msg := call(t, cs, "update_subscription", with("slug", "billing", "version", 1, "filter", "Label_2"), &sub); msg != "" || sub.Version != 2 {
			t.Fatalf("update = %+v, %s", sub, msg)
		}
		mustFail(t, call(t, cs, "update_subscription", with("slug", "billing", "version", 1, "trigger", "other"), nil), "not 1")
		mustFail(t, call(t, cs, "set_subscription_status", with("slug", "billing", "version", 2, "status", "gone"), nil), "status must be")
		call(t, cs, "set_subscription_status", with("slug", "billing", "version", 2, "status", "disabled"), &sub)
		if sub.Status != "disabled" || sub.Version != 3 {
			t.Fatalf("disabled = %+v", sub)
		}
		call(t, cs, "get_subscription", with("slug", "billing"), &sub)
		if sub.Filter != "Label_2" || sub.Version != 3 {
			t.Fatalf("read = %+v", sub)
		}
		call(t, cs, "set_subscription_status", with("slug", "billing", "version", 3, "status", "archived"), &sub)
		if sub.ArchivedAt == nil {
			t.Fatalf("archived = %+v", sub)
		}
		mustFail(t, call(t, cs, "get_subscription", with("slug", "billing"), nil), "no subscription")
		var subs struct {
			Subscriptions []mcpserver.Subscription `json:"subscriptions"`
		}
		call(t, cs, "list_subscriptions", me, &subs)
		if len(subs.Subscriptions) != 0 {
			t.Fatalf("listed = %+v", subs)
		}
		call(t, cs, "list_subscriptions", with("include_archived", true), &subs)
		if len(subs.Subscriptions) != 1 {
			t.Fatalf("with archived = %+v", subs)
		}
	})
}

func TestEventsAndNoticesAreScoped(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		e := newEnv(t, dsn)
		ctx := t.Context()
		for _, identity := range []string{"personal", "company"} {
			account := map[string]string{"personal": "me@example.com", "company": "work@example.com"}[identity]
			sub := storetest.Subscription(t, e.db, identity, "billing", account, "L", "gmail-billing")
			if _, err := e.db.Record(ctx, sub, []store.Change{{Item: "m-" + identity, Object: "t-" + identity}}, "1", time.Now(), store.StatusShadow); err != nil {
				t.Fatal(err)
			}
			if err := e.db.Notice(ctx, store.Notice{Kind: store.NoticeCursorExpired, SubscriptionID: sub.ID, Detail: "for " + identity}); err != nil {
				t.Fatal(err)
			}
		}
		cs := e.session(personalToken)
		var events struct {
			Events []mcpserver.Event `json:"events"`
		}
		call(t, cs, "list_events", map[string]any{"identity": "personal", "status": "shadow"}, &events)
		if len(events.Events) != 1 || events.Events[0].ObjectID != "t-personal" || events.Events[0].Subscription != "billing" {
			t.Fatalf("events = %+v", events)
		}
		mustFail(t, call(t, cs, "list_events", map[string]any{"identity": "personal", "limit": 500}, nil), "limit")
		var notices struct {
			Notices []mcpserver.Notice `json:"notices"`
		}
		call(t, cs, "list_notices", map[string]any{"identity": "personal"}, &notices)
		if len(notices.Notices) != 1 || notices.Notices[0].Detail != "for personal" {
			t.Fatalf("notices = %+v", notices)
		}
	})
}

func TestLoadTokens(t *testing.T) {
	write := func(body string) string {
		p := filepath.Join(t.TempDir(), "tokens.json")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	long := strings.Repeat("a", 32)
	if g, err := mcpserver.LoadTokens(write(`{"tokens":[{"token":"` + long + `","identities":["personal","*"]}]}`)); err != nil || len(g) != 1 {
		t.Fatalf("grants = %+v, %v", g, err)
	}
	for name, body := range map[string]string{
		"empty":       `{"tokens":[]}`,
		"short":       `{"tokens":[{"token":"short","identities":["personal"]}]}`,
		"duplicate":   `{"tokens":[{"token":"` + long + `","identities":["a"]},{"token":"` + long + `","identities":["b"]}]}`,
		"no identity": `{"tokens":[{"token":"` + long + `","identities":[]}]}`,
		"bad id":      `{"tokens":[{"token":"` + long + `","identities":["Bad"]}]}`,
		"unknown key": `{"tokens":[{"token":"` + long + `","identities":["a"],"scopes":{}}]}`,
	} {
		if _, err := mcpserver.LoadTokens(write(body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}
