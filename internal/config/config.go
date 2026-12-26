// Package config reads Gná's settings from environment variables. Only two of them
// matter for secrets: where the database is and the key that encrypts credentials in
// it. Accounts, subscriptions, OAuth clients and sink tokens live in the database, set
// with `gna`.
package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/progamesigner/gna/internal/secret"
)

type Config struct {
	// DatabaseURL is a SQLite path or a postgres:// URL.
	DatabaseURL      string
	Box              *secret.Box
	PollInterval     time.Duration
	ReloadInterval   time.Duration
	ResyncSkew       time.Duration
	BackoffBase      time.Duration
	BackoffMax       time.Duration
	WatchRenewBefore time.Duration
	WatchWarnBefore  time.Duration
}

func Load(env func(string) string) (Config, error) {
	get := func(name, fallback string) string {
		if v := env(name); v != "" {
			return v
		}
		return fallback
	}
	c := Config{DatabaseURL: get("GNA_DATABASE_URL", "/data/gna.db")}
	var errs []error
	box, err := secret.Open(env("GNA_SECRET_KEY"))
	if err != nil {
		errs = append(errs, err)
	}
	c.Box = box
	for _, d := range []struct {
		name     string
		fallback string
		dst      *time.Duration
	}{
		{"GNA_POLL_INTERVAL", "5m", &c.PollInterval},
		{"GNA_RELOAD_INTERVAL", "1m", &c.ReloadInterval},
		{"GNA_RESYNC_SKEW", "5m", &c.ResyncSkew},
		{"GNA_BACKOFF_BASE", "1s", &c.BackoffBase},
		{"GNA_BACKOFF_MAX", "5m", &c.BackoffMax},
		{"GNA_WATCH_RENEW_BEFORE", "48h", &c.WatchRenewBefore},
		{"GNA_WATCH_WARN_BEFORE", "24h", &c.WatchWarnBefore},
	} {
		v, err := time.ParseDuration(get(d.name, d.fallback))
		if err != nil || v <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration", d.name))
		}
		*d.dst = v
	}
	if c.WatchRenewBefore > 0 && c.WatchWarnBefore > 0 && c.WatchWarnBefore >= c.WatchRenewBefore {
		errs = append(errs, errors.New("GNA_WATCH_WARN_BEFORE must be shorter than GNA_WATCH_RENEW_BEFORE"))
	}
	return c, errors.Join(errs...)
}
