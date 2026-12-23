package oauth_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/oauth"
)

var client = oauth.Client{ID: "cid", Secret: "secret-value"}

func source(g *fakegmail.Server, refresh string) *oauth.Source {
	return &oauth.Source{
		TokenURL: g.URL + "/token",
		HTTP:     g.Server.Client(),
		Load: func(context.Context) (oauth.Client, oauth.Grant, error) {
			return client, oauth.Grant{RefreshToken: refresh}, nil
		},
	}
}

func TestRefreshesOnceAndCaches(t *testing.T) {
	g := fakegmail.New(t)
	s := source(g, "good-refresh")
	for range 2 {
		if tok, err := s.Token(t.Context()); err != nil || tok != "at-1" {
			t.Fatalf("token = %q, %v", tok, err)
		}
	}
	s.Invalidate()
	if tok, _ := s.Token(t.Context()); tok != "at-2" || g.TokensIssued() != 2 {
		t.Fatalf("token = %q after invalidate, issued %d", tok, g.TokensIssued())
	}
}

func TestRevokedRefreshTokenIsReported(t *testing.T) {
	g := fakegmail.New(t)
	s := source(g, "revoked")
	var reported error
	s.Revoked = func(_ context.Context, _ oauth.Grant, err error) { reported = err }
	_, err := s.Token(t.Context())
	if !oauth.IsRevoked(err) || reported == nil {
		t.Fatalf("err = %v, reported = %v", err, reported)
	}
}

func TestExchangeReturnsRefreshTokenAndScopes(t *testing.T) {
	g := fakegmail.New(t)
	tok, err := oauth.Exchange(t.Context(), g.Server.Client(), g.URL+"/token", client, "good-code", "verifier", "http://127.0.0.1/")
	if err != nil || tok.RefreshToken != "good-refresh" || len(tok.Scopes) != 3 {
		t.Fatalf("token = %#v, %v", tok, err)
	}
	if _, err := oauth.Exchange(t.Context(), g.Server.Client(), g.URL+"/token", client, "bad", "v", "r"); !oauth.IsRevoked(err) {
		t.Fatalf("bad code gave %v", err)
	}
}

func TestFormattingNeverShowsSecrets(t *testing.T) {
	g := fakegmail.New(t)
	s := source(g, "good-refresh")
	_, _ = s.Token(t.Context())
	tok, _ := oauth.Exchange(t.Context(), g.Server.Client(), g.URL+"/token", client, "good-code", "v", "r")
	grant := oauth.Grant{RefreshToken: "good-refresh"}
	text := fmt.Sprintf("%v %+v %#v %v %+v %#v %v %+v %#v %v %+v %#v",
		s, s, s, client, client, client, grant, grant, grant, tok, tok, tok)
	for _, secret := range []string{"secret-value", "good-refresh", "at-1", "at-2"} {
		if strings.Contains(text, secret) {
			t.Fatalf("%q leaked in %s", secret, text)
		}
	}
}

func TestGmail401RefreshesTheTokenAndRetries(t *testing.T) {
	g := fakegmail.New(t)
	s := source(g, "good-refresh")
	stale, _ := s.Token(t.Context())
	g.ExpireToken(stale)

	c := g.Client()
	c.Token, c.Invalidate = s.Token, s.Invalidate
	if _, err := c.Profile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if g.TokensIssued() != 2 {
		t.Fatalf("issued %d tokens", g.TokensIssued())
	}
}
