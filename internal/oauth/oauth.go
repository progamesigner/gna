// Package oauth speaks OAuth 2.0 to a token endpoint: it exchanges an authorization
// code for a refresh token, and turns the refresh token into cached access tokens.
package oauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Refresh this long before the stated expiry.
const early = time.Minute

// Client is the OAuth app registered with the provider.
type Client struct {
	ID     string `json:"client_id"`
	Secret string `json:"client_secret"`
}

func (c Client) String() string   { return "oauth.Client{" + c.ID + "}" }
func (c Client) GoString() string { return c.String() }

// Grant is what one account authorized: a refresh token and the scopes it carries.
type Grant struct {
	RefreshToken string `json:"refresh_token"`
}

func (Grant) String() string   { return "oauth.Grant{redacted}" }
func (Grant) GoString() string { return "oauth.Grant{redacted}" }

// Token is an access token with the scopes the provider says it carries.
type Token struct {
	Access       string
	RefreshToken string
	Expiry       time.Time
	Scopes       []string
}

func (t Token) String() string   { return fmt.Sprintf("oauth.Token{scopes: %v}", t.Scopes) }
func (t Token) GoString() string { return t.String() }

// Error is a refusal from the token endpoint. Code invalid_grant means the refresh
// token was revoked or expired and a person must authorize again.
type Error struct {
	Status int
	Code   string
}

func (e *Error) Error() string {
	return fmt.Sprintf("oauth: token endpoint answered %d %s", e.Status, e.Code)
}

// IsRevoked says whether err means a person must authorize again.
func IsRevoked(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == "invalid_grant"
}

// Exchange trades an authorization code (with its PKCE verifier) for tokens.
func Exchange(ctx context.Context, hc *http.Client, tokenURL string, c Client, code, verifier, redirectURI string) (Token, error) {
	return post(ctx, hc, tokenURL, url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {c.ID},
		"client_secret": {c.Secret},
		"code":          {code},
		"code_verifier": {verifier},
		"redirect_uri":  {redirectURI},
	})
}

// Refresh trades a refresh token for a new access token.
func Refresh(ctx context.Context, hc *http.Client, tokenURL string, c Client, g Grant) (Token, error) {
	return post(ctx, hc, tokenURL, url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {c.ID},
		"client_secret": {c.Secret},
		"refresh_token": {g.RefreshToken},
	})
}

func post(ctx context.Context, hc *http.Client, tokenURL string, form url.Values) (Token, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	res, err := hc.Do(req)
	if err != nil {
		return Token{}, fmt.Errorf("oauth: %w", err)
	}
	defer res.Body.Close()
	var body struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int    `json:"expires_in"`
		Scope        string `json:"scope"`
		Error        string `json:"error"`
	}
	_ = json.NewDecoder(res.Body).Decode(&body)
	if res.StatusCode != http.StatusOK || body.AccessToken == "" {
		code := body.Error
		if code == "" {
			code = "unknown"
		}
		return Token{}, &Error{Status: res.StatusCode, Code: code}
	}
	if body.ExpiresIn <= 0 {
		body.ExpiresIn = 3600
	}
	return Token{
		Access:       body.AccessToken,
		RefreshToken: body.RefreshToken,
		Expiry:       time.Now().Add(time.Duration(body.ExpiresIn) * time.Second),
		Scopes:       strings.Fields(body.Scope),
	}, nil
}

// Source caches one account's access token. Load reads the client and grant on every
// refresh, so a re-authorized account takes effect without a restart.
type Source struct {
	TokenURL string
	HTTP     *http.Client
	Load     func(context.Context) (Client, Grant, error)
	// Revoked runs when the provider refuses the refresh token.
	Revoked func(context.Context, error)

	mu    sync.Mutex
	token Token
}

func (s *Source) String() string   { return "oauth.Source{" + s.TokenURL + "}" }
func (s *Source) GoString() string { return s.String() }

// Token returns a cached access token, refreshing it when it is about to expire.
func (s *Source) Token(ctx context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token.Access != "" && time.Now().Before(s.token.Expiry.Add(-early)) {
		return s.token.Access, nil
	}
	s.token = Token{}
	client, grant, err := s.Load(ctx)
	if err != nil {
		return "", err
	}
	token, err := Refresh(ctx, s.HTTP, s.TokenURL, client, grant)
	if err != nil {
		if IsRevoked(err) && s.Revoked != nil {
			s.Revoked(ctx, err)
		}
		return "", err
	}
	s.token = token
	return token.Access, nil
}

// Invalidate drops the cached token, for example after an API answers 401.
func (s *Source) Invalidate() {
	s.mu.Lock()
	s.token = Token{}
	s.mu.Unlock()
}
