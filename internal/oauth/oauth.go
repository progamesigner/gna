// Package oauth speaks OAuth 2.0 to a token endpoint: it exchanges an authorization
// code for a refresh token, and turns the refresh token into cached access tokens.
package oauth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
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
	cfg := config(c, tokenURL)
	cfg.RedirectURL = redirectURI
	return convert(cfg.Exchange(withHTTP(ctx, hc), code, oauth2.VerifierOption(verifier)))
}

func Refresh(ctx context.Context, hc *http.Client, tokenURL string, c Client, g Grant) (Token, error) {
	cfg := config(c, tokenURL)
	return convert(cfg.TokenSource(withHTTP(ctx, hc), &oauth2.Token{RefreshToken: g.RefreshToken}).Token())
}

func config(c Client, tokenURL string) oauth2.Config {
	return oauth2.Config{ClientID: c.ID, ClientSecret: c.Secret, Endpoint: oauth2.Endpoint{TokenURL: tokenURL, AuthStyle: oauth2.AuthStyleInParams}}
}

func withHTTP(ctx context.Context, hc *http.Client) context.Context {
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	return context.WithValue(ctx, oauth2.HTTPClient, hc)
}

func convert(t *oauth2.Token, err error) (Token, error) {
	if err != nil {
		var e *oauth2.RetrieveError
		if errors.As(err, &e) {
			return Token{}, &Error{Status: e.Response.StatusCode, Code: e.ErrorCode}
		}
		return Token{}, err
	}
	scope, _ := t.Extra("scope").(string)
	return Token{Access: t.AccessToken, RefreshToken: t.RefreshToken, Expiry: t.Expiry, Scopes: strings.Fields(scope)}, nil
}

// Source caches one account's access token. Load reads the client and grant on every
// refresh, so a re-authorized account takes effect without a restart.
type Source struct {
	TokenURL string
	HTTP     *http.Client
	Load     func(context.Context) (Client, Grant, error)
	// Revoked runs when the provider refuses the grant's refresh token.
	Revoked func(context.Context, Grant, error)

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
			s.Revoked(ctx, grant, err)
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
