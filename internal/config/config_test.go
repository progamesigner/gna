package config

import (
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/secret"
)

func envOf(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	c, err := Load(envOf(map[string]string{"GNA_SECRET_KEY": secret.NewKey()}))
	if err != nil {
		t.Fatal(err)
	}
	if c.DatabaseURL != "/data/gna.db" || c.PollInterval != 5*time.Minute || c.Box == nil ||
		c.WatchRenewBefore != 48*time.Hour || c.WatchWarnBefore != 24*time.Hour {
		t.Fatalf("config = %+v", c)
	}
}

func TestWatchThresholdsRequireWarnShorterThanRenew(t *testing.T) {
	_, err := Load(envOf(map[string]string{
		"GNA_SECRET_KEY":         secret.NewKey(),
		"GNA_WATCH_RENEW_BEFORE": "12h",
		"GNA_WATCH_WARN_BEFORE":  "12h",
	}))
	if err == nil || !strings.Contains(err.Error(), "GNA_WATCH_WARN_BEFORE") {
		t.Fatalf("err = %v", err)
	}
}

func TestInvalidSettingsAreAllReported(t *testing.T) {
	_, err := Load(envOf(map[string]string{"GNA_POLL_INTERVAL": "soon"}))
	for _, want := range []string{"GNA_SECRET_KEY", "GNA_POLL_INTERVAL"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}
