package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/progamesigner/gna/internal/storetest"
)

func TestServeRequiresIdentity(t *testing.T) {
	for _, identity := range []string{"", "Company", "company:other", strings.Repeat("a", 65)} {
		t.Run(identity, func(t *testing.T) {
			t.Setenv("GNA_SUBSCRIPTIONS_IDENTITY", identity)
			if err := run(t.Context(), []string{"serve"}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "GNA_SUBSCRIPTIONS_IDENTITY") {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestConnectorAddRequiresIdentity(t *testing.T) {
	a := &app{}
	for _, identity := range []string{"", "Company", "company:other", strings.Repeat("a", 65)} {
		err := a.connectorAdd(t.Context(), []string{"google", "--identity", identity, "--account", "me@example.com"}, nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--identity") {
			t.Fatalf("identity %q: %v", identity, err)
		}
	}
	for _, identity := range []string{"personal", "company_1", "company-1", strings.Repeat("a", 64)} {
		err := a.connectorAdd(t.Context(), []string{"google", "--identity", identity}, nil, io.Discard)
		if err == nil || err.Error() != "--account is required" {
			t.Fatalf("identity %q: %v", identity, err)
		}
	}
}

func TestConnectorListShowsIdentity(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		if _, err := db.PutConnector(t.Context(), "company", "google", "me@example.com", nil, struct{}{}); err != nil {
			t.Fatal(err)
		}
		a := &app{db: db}
		var out bytes.Buffer
		if err := a.connectorList(t.Context(), &out); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "IDENTITY") || !strings.Contains(out.String(), "company") {
			t.Fatalf("list = %s", out.String())
		}
	})
}
