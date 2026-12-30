package config

import (
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/secret"
)

func envOf(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	c, err := Load(envOf(map[string]string{"GNA_SECRET_KEY": secret.NewKey(), "GNA_DATABASE_URL": "postgresql://localhost/gna"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.DatabaseURL != "postgresql://localhost/gna" || c.PollInterval != 5*time.Minute || c.Box == nil {
		t.Fatalf("config = %+v", c)
	}
}

func TestInvalidSettingsAreAllReported(t *testing.T) {
	_, err := Load(envOf(map[string]string{"GNA_POLL_INTERVAL": "soon"}))
	for _, want := range []string{"GNA_DATABASE_URL", "GNA_SECRET_KEY", "GNA_POLL_INTERVAL"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

func TestDatabaseURLRequiresPostgres(t *testing.T) {
	for _, dsn := range []string{"", "postgres://", "postgres:local", "local.db", "mysql://user:private@localhost/gna", "postgres://%zz", "postgres://user:private@localhost:bad/gna"} {
		_, err := Load(envOf(map[string]string{"GNA_SECRET_KEY": secret.NewKey(), "GNA_DATABASE_URL": dsn}))
		if err == nil || !strings.Contains(err.Error(), "GNA_DATABASE_URL") || strings.Contains(err.Error(), "private") {
			t.Errorf("expected a database URL error without credentials, got %v", err)
		}
	}
}
