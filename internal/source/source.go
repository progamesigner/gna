// Package source defines what a kind of external system (Gmail, Calendar, Drive…)
// implements so Gná can watch it. Adding a kind is code; adding an account is data.
package source

import (
	"context"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Result is one read of a subscription's state.
type Result struct {
	// Baseline means there was no cursor: Version marks "now" and nothing is reported.
	Baseline bool
	Version  string
	// Changes since the cursor, oldest first. Items already reported are skipped later.
	Changes []store.Change
}

type Source interface {
	// Name is the `source:` value in a subscription, e.g. "gmail".
	Name() string
	// FilterKey is the subscription key that narrows what to watch, e.g. "label".
	FilterKey() string
	// Connector is the kind of account this source reads through, e.g. "google".
	Connector() string
	// Scopes the account's connector must grant, and nothing broader is needed.
	Scopes() []string
	// Observe re-reads the state after cursor (nil before the baseline). Level-triggered:
	// it never relies on a notification's content.
	Observe(ctx context.Context, sub subscription.Subscription, cursor *store.Cursor) (Result, error)
}

// Option is one value a subscription's filter can take, e.g. a Gmail label.
type Option struct {
	Value string `json:"value"`
	Name  string `json:"name"`
	Kind  string `json:"kind"`
}

// Discoverer is a Source that can list the filter values an account offers.
type Discoverer interface {
	Discover(ctx context.Context, account string) ([]Option, error)
}
