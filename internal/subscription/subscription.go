// Package subscription defines what Gná watches: one source (e.g. Gmail) on one
// connector's account, narrowed by a source-specific spec, signalled to one Huginn
// trigger. Subscriptions live in Gná's database; this package validates them. A
// subscription grants no effect.
package subscription

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
)

// SpecVersion is the shape of spec this build writes and reads.
const SpecVersion = 1

const (
	StatusActive   = "active"
	StatusDisabled = "disabled"
	StatusArchived = "archived"
)

// Subscription is one runnable subscription, as the detector and sources use it.
type Subscription struct {
	// ID is the database row id.
	ID       int64
	Identity string
	// Slug is the subscription's name, unique within its identity among unarchived rows.
	Slug        string
	Source      string
	ConnectorID int64
	// Account is the connector's account, e.g. a Gmail address.
	Account string
	// Filter is what the source watches inside the account, e.g. a Gmail label id.
	Filter  string
	Trigger string
	// SpecHash fingerprints what the cursor depends on; a change starts a fresh baseline.
	SpecHash string
	// Version is the row's version when it was read; the cursor moves only while it holds.
	Version int
}

func (s Subscription) Key() string { return s.Identity + ":" + s.Slug }

var slug = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// ValidateSlug checks identities, subscription slugs and trigger names.
func ValidateSlug(name string) error {
	if !slug.MatchString(name) {
		return fmt.Errorf("must match %s", slug)
	}
	return nil
}

func ValidateIdentity(identity string) error {
	if err := ValidateSlug(identity); err != nil {
		return fmt.Errorf("identity %w", err)
	}
	return nil
}

// Route is the stored route_config: where a subscription's events go.
type Route struct {
	Trigger string `json:"trigger"`
}

// EncodeSpec builds the stored spec for a source whose filter lives under filterKey,
// e.g. {"label": "Label_1"} for Gmail.
func EncodeSpec(filterKey, filter string) (json.RawMessage, error) {
	if filter == "" {
		return nil, fmt.Errorf("%s must be non-empty", filterKey)
	}
	return json.Marshal(map[string]string{filterKey: filter})
}

// DecodeSpec reads the filter back; the spec must hold exactly filterKey.
func DecodeSpec(spec json.RawMessage, version int, filterKey string) (string, error) {
	if version != SpecVersion {
		return "", fmt.Errorf("spec version %d is not supported (want %d)", version, SpecVersion)
	}
	var m map[string]string
	if err := json.Unmarshal(spec, &m); err != nil {
		return "", fmt.Errorf("spec: %w", err)
	}
	if len(m) != 1 || m[filterKey] == "" {
		return "", fmt.Errorf("spec must hold only a non-empty %q", filterKey)
	}
	return m[filterKey], nil
}

func EncodeRoute(trigger string) (json.RawMessage, error) {
	if err := ValidateSlug(trigger); err != nil {
		return nil, fmt.Errorf("trigger %w", err)
	}
	return json.Marshal(Route{Trigger: trigger})
}

func DecodeRoute(raw json.RawMessage) (Route, error) {
	var r Route
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return Route{}, fmt.Errorf("route_config: %w", err)
	}
	if err := ValidateSlug(r.Trigger); err != nil {
		return Route{}, fmt.Errorf("route_config trigger %w", err)
	}
	return r, nil
}

// SpecHash fingerprints the source, the connector and the spec. A cursor taken under
// another hash belongs to a different watch and is not reused.
func SpecHash(source string, connectorID int64, spec json.RawMessage, version int) (string, error) {
	var canonical any
	if err := json.Unmarshal(spec, &canonical); err != nil {
		return "", err
	}
	body, err := json.Marshal(canonical) // maps marshal with sorted keys
	if err != nil {
		return "", err
	}
	h := sha256.New()
	for _, part := range []string{source, strconv.FormatInt(connectorID, 10), strconv.Itoa(version), string(body)} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ErrUnknownSource marks a source this build cannot watch.
var ErrUnknownSource = errors.New("unknown source")

// FilterKey returns the spec key of a known source.
func FilterKey(filterKeys map[string]string, source string) (string, error) {
	key, ok := filterKeys[source]
	if !ok {
		known := make([]string, 0, len(filterKeys))
		for k := range filterKeys {
			known = append(known, k)
		}
		slices.Sort(known)
		return "", fmt.Errorf("%w %q (known: %v)", ErrUnknownSource, source, known)
	}
	return key, nil
}
