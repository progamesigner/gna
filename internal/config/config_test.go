package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/secret"
)

func load(t *testing.T, yaml string) (Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GNA_CONFIG_FILE", path)
	return Load()
}

func TestDefaults(t *testing.T) {
	t.Setenv("GNA_SECRET_KEY", secret.NewKey())
	t.Setenv("GNA_TEST_PASSWORD", "p4ss")
	c, err := load(t, "version: 1\ndatabase_url: postgresql://gna:${GNA_TEST_PASSWORD}@localhost/gna\nsecret_key: ${GNA_SECRET_KEY}\nresync_skew: 2h\n")
	if err != nil {
		t.Fatal(err)
	}
	if c.DatabaseURL != "postgresql://gna:p4ss@localhost/gna" || c.PollInterval != 5*time.Minute || c.ResyncSkew != 2*time.Hour || c.Box == nil {
		t.Fatalf("config = %+v", c)
	}
}

func TestInvalidSettingsAreAllReported(t *testing.T) {
	_, err := load(t, "version: 1\ndatabase_url: ${GNA_TEST_UNSET}\npoll_interval: soon\n")
	for _, want := range []string{"test.yaml", "${GNA_TEST_UNSET}", "database_url", "secret_key", "poll_interval"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

func TestVersionAndKeysAreChecked(t *testing.T) {
	for yaml, want := range map[string]string{
		"":                         "unsupported config version (none); expected 1",
		"poll_interval: 5m\n":      "unsupported config version (none); expected 1",
		"version: 2\nnew_key: x\n": "unsupported config version 2; expected 1",
		"version: 1\nnew_key: x\n": "new_key",
	} {
		if _, err := load(t, yaml); err == nil || !strings.Contains(err.Error(), "test.yaml: ") || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", yaml, err, want)
		}
	}
}

func TestDatabaseURLRequiresPostgres(t *testing.T) {
	t.Setenv("GNA_SECRET_KEY", secret.NewKey())
	for _, dsn := range []string{"", "postgres://", "postgres:local", "local.db", "mysql://user:private@localhost/gna", "postgres://%zz", "postgres://user:private@localhost:bad/gna"} {
		t.Setenv("GNA_DATABASE_URL", dsn)
		_, err := load(t, "version: 1\ndatabase_url: ${GNA_DATABASE_URL}\nsecret_key: ${GNA_SECRET_KEY}\n")
		if err == nil || !strings.Contains(err.Error(), "database_url") || strings.Contains(err.Error(), "private") {
			t.Errorf("expected a database URL error without credentials, got %v", err)
		}
	}
}
