// Package connector manages connectors: one authorized account of one kind, whose
// token is stored encrypted in the database. Sources read accounts through them.
package connector

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/progamesigner/gna/internal/oauth"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

const (
	KindGoogle = "google"
	// GoogleClientName is where `gna google client set` stores the OAuth app.
	GoogleClientName = "google.client"
	googleScope      = "https://www.googleapis.com/auth/"
)

// Scopes Google adds for the identity check; they read only the address.
var identityScopes = []string{"openid", "email", googleScope + "userinfo.email"}

// GoogleScope expands a short name such as gmail.metadata to Google's scope URL.
func GoogleScope(name string) string {
	if strings.Contains(name, "://") {
		return name
	}
	return googleScope + name
}

type Google struct {
	Store *store.Store
	HTTP  *http.Client
	// Endpoints; empty means Google's.
	AuthURL, TokenURL, UserInfoURL string

	mu      sync.Mutex
	sources map[string]*oauth.Source
}

func (g *Google) authURL() string {
	return or(g.AuthURL, "https://accounts.google.com/o/oauth2/v2/auth")
}
func (g *Google) tokenURL() string {
	return or(g.TokenURL, "https://oauth2.googleapis.com/token")
}
func (g *Google) userInfoURL() string {
	return or(g.UserInfoURL, "https://openidconnect.googleapis.com/v1/userinfo")
}

func or(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

func (g *Google) SetClient(ctx context.Context, c oauth.Client) error {
	if c.ID == "" || c.Secret == "" {
		return errors.New("client id and secret are both required")
	}
	return g.Store.SetCredential(ctx, GoogleClientName, c)
}

func (g *Google) client(ctx context.Context) (oauth.Client, error) {
	var c oauth.Client
	err := g.Store.Credential(ctx, GoogleClientName, &c)
	if errors.Is(err, store.ErrNotFound) {
		err = errors.New("no Google OAuth client; run `gna google client set` first")
	}
	return c, err
}

// Add runs the consent flow for account and stores the connector once the grant is
// checked: exactly the requested scopes, for that very account. The browser returns
// to a loopback listener; when Gná runs elsewhere (e.g. in a pod), either forward the
// listener's port or paste the address the browser ends on into in.
func (g *Google) Add(ctx context.Context, identity, account string, scopes []string, listen string, in io.Reader, out io.Writer) (store.Connector, error) {
	if err := subscription.ValidateIdentity(identity); err != nil {
		return store.Connector{}, err
	}
	owner, err := g.Store.Connector(ctx, store.ConnectorRef(KindGoogle, account))
	if err == nil && owner.Identity != identity {
		return store.Connector{}, fmt.Errorf("connector %s belongs to identity %s, cannot add under identity %s", owner.Ref(), owner.Identity, identity)
	}
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return store.Connector{}, err
	}
	client, err := g.client(ctx)
	if err != nil {
		return store.Connector{}, err
	}
	requested := make([]string, 0, len(scopes))
	for _, s := range scopes {
		requested = append(requested, GoogleScope(s))
	}
	if len(requested) == 0 {
		return store.Connector{}, errors.New("at least one scope is required")
	}
	ln, err := net.Listen("tcp", or(listen, "127.0.0.1:0"))
	if err != nil {
		return store.Connector{}, err
	}
	defer ln.Close()
	redirect := redirectURL(ln.Addr().(*net.TCPAddr))
	verifier, state := random(), random()
	challenge := sha256.Sum256([]byte(verifier))

	q := url.Values{
		"client_id":             {client.ID},
		"redirect_uri":          {redirect},
		"response_type":         {"code"},
		"scope":                 {strings.Join(append(slices.Clone(requested), "openid", "email"), " ")},
		"access_type":           {"offline"},
		"prompt":                {"consent"},
		"login_hint":            {account},
		"state":                 {state},
		"code_challenge":        {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}
	fmt.Fprintf(out, "Open this address in any browser and sign in as %s:\n\n%s\n\n", account, g.authURL()+"?"+q.Encode())
	fmt.Fprintf(out, "After consent the browser goes to %s\n", redirect)
	fmt.Fprintln(out, "- If gna runs on the browser's machine, it continues by itself.")
	fmt.Fprintln(out, "- If gna runs elsewhere (a pod, over SSH), that page will not load: copy the whole")
	fmt.Fprintln(out, "  address from the browser's address bar and paste it below. It works only once.")
	port := ln.Addr().(*net.TCPAddr).Port
	if listen == "" || strings.HasSuffix(listen, ":0") {
		fmt.Fprintln(out, "- To skip pasting, run again with --listen 127.0.0.1:8085 and forward that port,")
		fmt.Fprintln(out, "  e.g. kubectl port-forward POD 8085:8085 or ssh -L 8085:127.0.0.1:8085 HOST.")
	} else {
		fmt.Fprintf(out, "- Or forward port %d to the browser's machine,\n", port)
		fmt.Fprintf(out, "  e.g. kubectl port-forward POD %d:%d or ssh -L %d:127.0.0.1:%d HOST.\n", port, port, port, port)
	}
	fmt.Fprint(out, "Waiting for the browser or a pasted address: ")

	code, err := waitForCode(ctx, ln, in, state)
	if err != nil {
		return store.Connector{}, err
	}
	token, err := oauth.Exchange(ctx, g.HTTP, g.tokenURL(), client, code, verifier, redirect)
	if err != nil {
		return store.Connector{}, err
	}
	if token.RefreshToken == "" {
		return store.Connector{}, errors.New("google returned no refresh token; remove Gná's access at https://myaccount.google.com/permissions and try again")
	}
	if err := g.check(ctx, account, requested, token); err != nil {
		return store.Connector{}, err
	}
	c, err := g.Store.PutConnector(ctx, identity, KindGoogle, account, requested, oauth.Grant{RefreshToken: token.RefreshToken})
	if err == nil {
		g.forget(c.Account)
		fmt.Fprintf(out, "\nConnected %s with %s.\n", c.Ref(), strings.Join(requested, " "))
	}
	return c, err
}

// check accepts a token only for the expected account and only with the requested
// scopes: Google lets people untick scopes, and an older grant can carry broader ones.
func (g *Google) check(ctx context.Context, account string, requested []string, token oauth.Token) error {
	for _, s := range requested {
		if !slices.Contains(token.Scopes, s) {
			return fmt.Errorf("the grant lacks %s", s)
		}
	}
	for _, s := range token.Scopes {
		if !slices.Contains(requested, s) && !slices.Contains(identityScopes, s) {
			return fmt.Errorf("the grant carries %s, which was not requested; revoke it at https://myaccount.google.com/permissions", s)
		}
	}
	email, err := g.email(ctx, token.Access)
	if err != nil {
		return err
	}
	if !strings.EqualFold(email, account) {
		return fmt.Errorf("signed in as %s, not %s", email, account)
	}
	return nil
}

func (g *Google) email(ctx context.Context, access string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.userInfoURL(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+access)
	hc := g.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	res, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	var body struct {
		Email    string `json:"email"`
		Verified bool   `json:"email_verified"`
	}
	if res.StatusCode != http.StatusOK || json.NewDecoder(res.Body).Decode(&body) != nil || !body.Verified {
		return "", fmt.Errorf("cannot confirm the account's address (HTTP %d)", res.StatusCode)
	}
	return body.Email, nil
}

// Verify refreshes the connector's token and checks its account and scopes again. A
// refused token marks the connector revoked.
func (g *Google) Verify(ctx context.Context, id string) error {
	c, err := g.Store.Connector(ctx, id)
	if err != nil {
		return err
	}
	client, grant, err := g.load(ctx, c.Account)
	if err != nil {
		return err
	}
	token, err := oauth.Refresh(ctx, g.HTTP, g.tokenURL(), client, grant)
	if oauth.IsRevoked(err) {
		_, _ = g.Store.RevokeConnector(ctx, id, grant)
		return fmt.Errorf("%s: Google refused the token; run `gna connector add google --identity %s --account %s` again", id, c.Identity, c.Account)
	}
	if err != nil {
		return err
	}
	if err := g.check(ctx, c.Account, c.Scopes, token); err != nil {
		return fmt.Errorf("%s: %w", id, err)
	}
	return g.Store.MarkConnector(ctx, id, store.ConnectorActive)
}

func (g *Google) load(ctx context.Context, account string) (oauth.Client, oauth.Grant, error) {
	client, err := g.client(ctx)
	if err != nil {
		return client, oauth.Grant{}, err
	}
	var grant oauth.Grant
	err = g.Store.ConnectorToken(ctx, store.ConnectorRef(KindGoogle, account), &grant)
	if errors.Is(err, store.ErrNotFound) {
		err = fmt.Errorf("no Google connector for %s", account)
	}
	return client, grant, err
}

// Tokens returns the cached access-token source for account. A refused refresh token
// marks the connector revoked and leaves a notice.
func (g *Google) Tokens(account string) *oauth.Source {
	account = strings.ToLower(account)
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sources == nil {
		g.sources = map[string]*oauth.Source{}
	}
	if s, ok := g.sources[account]; ok {
		return s
	}
	id := store.ConnectorRef(KindGoogle, account)
	s := &oauth.Source{
		TokenURL: g.tokenURL(),
		HTTP:     g.HTTP,
		Load:     func(ctx context.Context) (oauth.Client, oauth.Grant, error) { return g.load(ctx, account) },
		Revoked: func(ctx context.Context, refused oauth.Grant, err error) {
			if revoked, _ := g.Store.RevokeConnector(ctx, id, refused); !revoked {
				return
			}
			if c, readErr := g.Store.Connector(ctx, id); readErr == nil {
				_ = g.Store.Notice(ctx, store.Notice{Kind: store.NoticeConnectorRevoked, ConnectorID: c.ID, Detail: err.Error()})
			}
		},
	}
	g.sources[account] = s
	return s
}

func (g *Google) forget(account string) {
	g.mu.Lock()
	delete(g.sources, account)
	g.mu.Unlock()
}

// ErrRevoked means the provider refused the account's token; a person must authorize again.
var ErrRevoked = errors.New("revoked")

// Check says why a source needing scopes cannot read account now, or nil. It returns
// store.ErrUnreadable when the database does not say.
func (g *Google) Check(ctx context.Context, identity, account string, scopes []string) error {
	c, err := g.Store.Connector(ctx, store.ConnectorRef(KindGoogle, account))
	if errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("no Google connector for %s", account)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", store.ErrUnreadable, err)
	}
	if c.Identity != identity {
		return fmt.Errorf("subscription identity %s cannot read connector %s owned by identity %s", identity, c.Ref(), c.Identity)
	}
	if c.Status != store.ConnectorActive {
		if c.Status == store.ConnectorRevoked {
			return fmt.Errorf("connector %s is %w", c.Ref(), ErrRevoked)
		}
		return fmt.Errorf("connector %s is %s", c.Ref(), c.Status)
	}
	for _, s := range scopes {
		if !slices.Contains(c.Scopes, s) {
			return fmt.Errorf("connector %s lacks %s", c.Ref(), s)
		}
	}
	return nil
}

// redirectURL is the loopback address Google sends the browser back to. A listener on
// every interface (0.0.0.0, ::) still gets 127.0.0.1: Google accepts only loopback.
func redirectURL(addr *net.TCPAddr) string {
	host := addr.IP.String()
	if addr.IP.IsUnspecified() {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(addr.Port)) + "/"
}

// pastedQuery reads the redirect's query from what a person pasted: the whole address,
// or only its query, with or without the leading "?" and surrounding quotes.
func pastedQuery(line string) (url.Values, error) {
	line = strings.Trim(strings.TrimSpace(line), `"'`)
	if !strings.Contains(line, "://") {
		return url.ParseQuery(strings.TrimPrefix(line, "?"))
	}
	u, err := url.Parse(line)
	if err != nil {
		return nil, err
	}
	return u.Query(), nil
}

func random() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// waitForCode returns the authorization code from whichever arrives first: the
// browser's redirect to ln, or a pasted redirect address on in.
func waitForCode(ctx context.Context, ln net.Listener, in io.Reader, state string) (string, error) {
	type result struct {
		code string
		err  error
	}
	done := make(chan result, 2)
	parse := func(q url.Values) result {
		switch {
		case q.Get("error") != "":
			return result{err: fmt.Errorf("authorization refused: %s", q.Get("error"))}
		case q.Get("state") != state:
			return result{err: errors.New("state mismatch; start again")}
		case q.Get("code") == "":
			return result{err: errors.New("no authorization code in the redirect")}
		}
		return result{code: q.Get("code")}
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ignore anything that is not the redirect, such as the browser's favicon request.
		if r.URL.Path != "/" || !r.URL.Query().Has("state") {
			http.NotFound(w, r)
			return
		}
		res := parse(r.URL.Query())
		if res.err != nil {
			http.Error(w, res.err.Error(), http.StatusBadRequest)
		} else {
			fmt.Fprintln(w, "Gná received the authorization. You can close this tab.")
		}
		select {
		case done <- res:
		default:
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	if in != nil {
		go func() {
			line, err := bufio.NewReader(in).ReadString('\n')
			line = strings.TrimSpace(line)
			if line == "" {
				if err != nil {
					return // no terminal input; wait for the browser
				}
				done <- result{err: errors.New("empty input")}
				return
			}
			q, err := pastedQuery(line)
			if err != nil {
				done <- result{err: fmt.Errorf("cannot parse the pasted address: %w", err)}
				return
			}
			done <- parse(q)
		}()
	}
	select {
	case r := <-done:
		return r.code, r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}
