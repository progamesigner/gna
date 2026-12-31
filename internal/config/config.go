// Package config reads Gná's settings from environment variables. Only two of them
// matter for secrets: where the database is and the key that encrypts credentials in
// it. Accounts, subscriptions, OAuth clients and sink tokens live in the database, set
// with `gna`.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/progamesigner/gna/internal/secret"
)

type Config struct {
	DatabaseURL    string
	Box            *secret.Box
	PollInterval   time.Duration
	ReloadInterval time.Duration
	ResyncSkew     time.Duration
	BackoffBase    time.Duration
	BackoffMax     time.Duration
}

func Load(env func(string) string) (Config, error) {
	get := func(name, fallback string) string {
		if v := env(name); v != "" {
			return v
		}
		return fallback
	}
	c := Config{DatabaseURL: env("GNA_DATABASE_URL")}
	var errs []error
	u, err := url.Parse(c.DatabaseURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		!strings.HasPrefix(c.DatabaseURL, u.Scheme+"://") || (u.Host == "" && u.Path == "" && u.RawQuery == "") {
		errs = append(errs, errors.New("set GNA_DATABASE_URL to a PostgreSQL URL starting with postgres:// or postgresql://"))
	}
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
		{"GNA_RESYNC_SKEW", "24h", &c.ResyncSkew},
		{"GNA_BACKOFF_BASE", "1s", &c.BackoffBase},
		{"GNA_BACKOFF_MAX", "5m", &c.BackoffMax},
	} {
		v, err := time.ParseDuration(get(d.name, d.fallback))
		if err != nil || v <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration", d.name))
		}
		*d.dst = v
	}
	return c, errors.Join(errs...)
}
