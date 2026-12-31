package connector_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

const account = "me@example.com"

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type fixture struct {
	t  *testing.T
	g  *fakegmail.Server
	db *store.Store
	c  *connector.Google
	// listen and out are the flag and the screen of the last add.
	listen string
	out    *syncBuffer
}

func newFixture(t *testing.T) *fixture {
	g := fakegmail.New(t)
	db := storetest.Open(t, storetest.DSN(t))
	c := &connector.Google{Store: db, HTTP: g.Server.Client(),
		AuthURL: "https://auth.invalid/auth", TokenURL: g.URL + "/token", UserInfoURL: g.URL + "/userinfo"}
	if err := c.SetClient(t.Context(), oauth.Client{ID: "cid", Secret: "csecret"}); err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, g: g, db: db, c: c}
}

// add runs the consent flow; answer gets the consent address and plays the browser.
func (f *fixture) add(in io.Reader, answer func(auth *url.URL)) (store.Connector, error) {
	out := &syncBuffer{}
	f.out = out
	type result struct {
		c   store.Connector
		err error
	}
	done := make(chan result, 1)
	go func() {
		c, err := f.c.Add(f.t.Context(), "personal", account, []string{"gmail.metadata"}, f.listen, in, out)
		done <- result{c, err}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(out.String(), "Waiting") {
		if time.Now().After(deadline) {
			f.t.Fatalf("no consent address in %q", out.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "https://auth.invalid/auth?") {
			u, _ := url.Parse(line)
			answer(u)
		}
	}
	r := <-done
	return r.c, r.err
}

// browser follows the redirect the way a browser on the same machine would.
func (f *fixture) browser(code string) func(*url.URL) {
	return func(auth *url.URL) {
		q := auth.Query()
		if q.Get("code_challenge_method") != "S256" || q.Get("login_hint") != account ||
			!strings.Contains(q.Get("scope"), gmail.ScopeMetadata) {
			f.t.Errorf("consent address %s", auth)
		}
		res, err := http.Get(q.Get("redirect_uri") + "?" + url.Values{"code": {code}, "state": {q.Get("state")}}.Encode())
		if err == nil {
			res.Body.Close()
		}
	}
}

func TestAddThroughLoopbackStoresAnActiveConnector(t *testing.T) {
	f := newFixture(t)
	c, err := f.add(nil, f.browser("good-code"))
	if err != nil || c.Ref() != "google:me@example.com" {
		t.Fatalf("connector = %+v, %v", c, err)
	}
	if err := f.c.Check(t.Context(), "personal", account, []string{gmail.ScopeMetadata}); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Check(t.Context(), "personal", account, []string{"https://www.googleapis.com/auth/drive"}); err == nil {
		t.Fatal("a connector must not satisfy a scope it lacks")
	}
	if tok, err := f.c.Tokens(account).Token(t.Context()); err != nil || tok == "" {
		t.Fatalf("token = %q, %v", tok, err)
	}
}

func TestAddAcceptsAPastedRedirect(t *testing.T) {
	f := newFixture(t)
	r, w := io.Pipe()
	_, err := f.add(r, func(auth *url.URL) {
		q := auth.Query()
		go io.WriteString(w, "http://localhost:1/?state="+url.QueryEscape(q.Get("state"))+"&code=good-code\n")
	})
	if err != nil {
		t.Fatal(err)
	}
}

// From a pod, people paste what the address bar shows; often only the query survives.
func TestAddAcceptsAPastedQuery(t *testing.T) {
	for name, format := range map[string]string{
		"query":        "state=%s&code=good-code\n",
		"quoted query": "'?state=%s&code=good-code'\n",
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			r, w := io.Pipe()
			_, err := f.add(r, func(auth *url.URL) {
				go fmt.Fprintf(w, format, url.QueryEscape(auth.Query().Get("state")))
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A listener on every interface still sends Google a loopback redirect, and the
// instructions name the port to forward.
func TestAddOnAllInterfacesRedirectsToLoopback(t *testing.T) {
	f := newFixture(t)
	f.listen = "0.0.0.0:0"
	var redirect string
	_, err := f.add(nil, func(auth *url.URL) {
		redirect = auth.Query().Get("redirect_uri")
		f.browser("good-code")(auth)
	})
	if err != nil || !strings.HasPrefix(redirect, "http://127.0.0.1:") {
		t.Fatalf("redirect %s, %v", redirect, err)
	}
	if !strings.Contains(f.out.String(), "kubectl port-forward") {
		t.Fatalf("no port-forward hint in %q", f.out.String())
	}
}

func TestAddRejectsBadGrants(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(*fakegmail.Server)
		code  string
		want  string
	}{
		"other account": {func(g *fakegmail.Server) { g.Email = "someone@example.com" }, "good-code", "signed in as someone@example.com"},
		"extra scope": {func(g *fakegmail.Server) {
			g.Scopes = append(g.Scopes, "https://www.googleapis.com/auth/gmail.modify")
		}, "good-code", "was not requested"},
		"unticked scope": {func(g *fakegmail.Server) { g.Scopes = []string{"openid"} }, "good-code", "lacks"},
		"bad code":       {func(*fakegmail.Server) {}, "stolen", "invalid_grant"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			tc.setup(f.g)
			_, err := f.add(nil, f.browser(tc.code))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if _, err := f.db.Connector(t.Context(), "google:"+account); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("a rejected grant was stored: %v", err)
			}
		})
	}
}

func TestStateMismatchIsRejected(t *testing.T) {
	f := newFixture(t)
	_, err := f.add(nil, func(auth *url.URL) {
		res, err := http.Get(auth.Query().Get("redirect_uri") + "?code=good-code&state=forged")
		if err == nil {
			res.Body.Close()
		}
	})
	if err == nil || !strings.Contains(err.Error(), "state") {
		t.Fatalf("err = %v", err)
	}
}

const addAgain = "gna connector add google --identity personal --account " + account

func TestRevokedGrantMarksTheConnector(t *testing.T) {
	f := newFixture(t)
	if _, err := f.add(nil, f.browser("good-code")); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Verify(t.Context(), "google:"+account); err != nil {
		t.Fatal(err)
	}
	f.g.RefreshToken = "rotated" // Google no longer accepts the stored one.
	if err := f.c.Verify(t.Context(), "google:"+account); err == nil {
		t.Fatal("verify passed with a revoked grant")
	}
	if err := f.c.Check(t.Context(), "personal", account, nil); !errors.Is(err, connector.ErrRevoked) || !strings.Contains(err.Error(), addAgain) {
		t.Fatalf("check = %v", err)
	}
}

func TestServingWithARevokedGrantLeavesANotice(t *testing.T) {
	f := newFixture(t)
	if _, err := f.add(nil, f.browser("good-code")); err != nil {
		t.Fatal(err)
	}
	f.g.RefreshToken = "rotated"
	for range 3 { // ticks go on until the next reload pauses the subscription
		if _, err := f.c.Tokens(account).Token(context.Background()); !oauth.IsRevoked(err) {
			t.Fatalf("err = %v", err)
		}
	}
	n, _ := f.db.Notices(t.Context())
	if len(n) != 1 || n[0].Kind != "connector_revoked" || !strings.Contains(n[0].Detail, addAgain) || n[0].Subject != "google:"+account {
		t.Fatalf("notices = %+v", n)
	}
	if c, _ := f.db.Connector(t.Context(), "google:"+account); c.Status != store.ConnectorRevoked {
		t.Fatalf("status = %s", c.Status)
	}
}

// `gna connector add` can finish while a refresh with the old token is still in flight.
func TestRefusingAnOldGrantKeepsTheNewOne(t *testing.T) {
	refresh := map[string]func(*fixture) error{
		"serve":  func(f *fixture) error { _, err := f.c.Tokens(account).Token(t.Context()); return err },
		"verify": func(f *fixture) error { return f.c.Verify(t.Context(), "google:"+account) },
	}
	for name, run := range refresh {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			if _, err := f.add(nil, f.browser("good-code")); err != nil {
				t.Fatal(err)
			}
			f.g.RefreshToken = "rotated"
			hc := *f.c.HTTP
			hc.Transport = beforeRequest{hc.Transport, func() {
				if _, err := f.db.PutConnector(t.Context(), "personal", "google", account, []string{gmail.ScopeMetadata},
					oauth.Grant{RefreshToken: "rotated"}); err != nil {
					t.Error(err)
				}
			}}
			f.c.HTTP = &hc
			if err := run(f); err == nil {
				t.Fatal("the old token was accepted")
			}
			if c, _ := f.db.Connector(t.Context(), "google:"+account); c.Status != store.ConnectorActive {
				t.Fatalf("the new grant is %s without being tried", c.Status)
			}
			if n, _ := f.db.Notices(t.Context()); len(n) != 0 {
				t.Fatalf("notices = %+v", n)
			}
		})
	}
}

type beforeRequest struct {
	next http.RoundTripper
	run  func()
}

func (b beforeRequest) RoundTrip(r *http.Request) (*http.Response, error) {
	b.run()
	return b.next.RoundTrip(r)
}

func TestAddNeedsAClient(t *testing.T) {
	f := newFixture(t)
	if err := f.db.DeleteCredential(t.Context(), connector.GoogleClientName); err != nil {
		t.Fatal(err)
	}
	_, err := f.c.Add(t.Context(), "personal", account, []string{"gmail.metadata"}, "", nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "gna google client set") {
		t.Fatalf("err = %v", err)
	}
}
