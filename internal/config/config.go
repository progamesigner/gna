// Package config reads Gná's settings from a YAML file. Accounts, subscriptions, OAuth
// clients and sink tokens live in the database, set with `gna`.
package config

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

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

type file struct {
	Version        string
	DatabaseURL    string `yaml:"database_url"`
	SecretKey      string `yaml:"secret_key"`
	PollInterval   string `yaml:"poll_interval"`
	ReloadInterval string `yaml:"reload_interval"`
	ResyncSkew     string `yaml:"resync_skew"`
	BackoffBase    string `yaml:"backoff_base"`
	BackoffMax     string `yaml:"backoff_max"`
}

var variable = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Load reads the file that GNA_CONFIG_FILE names, or gna.yaml.
func Load() (Config, error) {
	path := cmp.Or(os.Getenv("GNA_CONFIG_FILE"), "gna.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("%w; copy gna.example.yaml there or set GNA_CONFIG_FILE", err)
	}
	c, err := parse(raw)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

func parse(raw []byte) (Config, error) {
	var head struct{ Version string }
	if err := yaml.Unmarshal(raw, &head); err != nil {
		return Config{}, err
	}
	if head.Version != "1" {
		return Config{}, fmt.Errorf("unsupported config version %s; expected 1", cmp.Or(head.Version, "(none)"))
	}
	var f file
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return Config{}, err
	}
	var errs []error
	expand := func(s string) string {
		return variable.ReplaceAllStringFunc(s, func(match string) string {
			value, ok := os.LookupEnv(match[2 : len(match)-1])
			if !ok {
				errs = append(errs, fmt.Errorf("unset variable %s", match))
			}
			return value
		})
	}
	c := Config{DatabaseURL: expand(f.DatabaseURL)}
	u, err := url.Parse(c.DatabaseURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		!strings.HasPrefix(c.DatabaseURL, u.Scheme+"://") || (u.Host == "" && u.Path == "" && u.RawQuery == "") {
		errs = append(errs, errors.New("database_url must be a PostgreSQL URL starting with postgres:// or postgresql://"))
	}
	c.Box, err = secret.Open(expand(f.SecretKey))
	if err != nil {
		errs = append(errs, fmt.Errorf("secret_key: %w", err))
	}
	for _, d := range []struct {
		name, value, fallback string
		dst                   *time.Duration
	}{
		{"poll_interval", f.PollInterval, "5m", &c.PollInterval},
		{"reload_interval", f.ReloadInterval, "1m", &c.ReloadInterval},
		{"resync_skew", f.ResyncSkew, "24h", &c.ResyncSkew},
		{"backoff_base", f.BackoffBase, "1s", &c.BackoffBase},
		{"backoff_max", f.BackoffMax, "5m", &c.BackoffMax},
	} {
		v, err := time.ParseDuration(cmp.Or(expand(d.value), d.fallback))
		if err != nil || v <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration", d.name))
		}
		*d.dst = v
	}
	return c, errors.Join(errs...)
}
