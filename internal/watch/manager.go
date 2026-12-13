package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Manager reconciles the subscription source with running workers on every reload.
//
// A record that is malformed, duplicated or gone is dropped at once (its worker stops
// and its cursor is cleared) and leaves a notice; the last good version is never kept.
// A valid record whose account cannot be read right now (no active connector, missing
// scope) is paused instead: its cursor stays, so it catches up once the account is
// authorized again.
type Manager struct {
	Source subscription.Source
	// FilterKeys maps each source kind to its filter key, e.g. "gmail" to "label".
	FilterKeys map[string]string
	// Check says why sub cannot run now, or nil when it can.
	Check   func(context.Context, subscription.Subscription) error
	Store   *store.Store
	Tick    TickFunc
	Poll    time.Duration
	Backoff Backoff
	Log     *slog.Logger

	mu       sync.Mutex
	running  map[string]*running
	problems map[string]store.Notice
	paused   map[string]store.Notice
}

type running struct {
	ref    string
	sub    subscription.Subscription
	worker *Worker
}

// Run reloads every interval until ctx ends, then stops all workers.
func (m *Manager) Run(ctx context.Context, interval time.Duration) {
	defer m.StopAll()
	for {
		m.Reload(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// Hint asks one subscription's worker to tick now; false when it is not running.
func (m *Manager) Hint(identity, id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.running[identity+":"+id]
	if ok && r.worker != nil {
		r.worker.Hint()
		return true
	}
	return false
}

func (m *Manager) Worker(identity, id string) *Worker {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.running[identity+":"+id]; ok {
		return r.worker
	}
	return nil
}

func (r *running) stop() {
	if r.worker != nil {
		r.worker.Stop()
		r.worker = nil
	}
}

func (m *Manager) StopAll() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id, r := range m.running {
		r.stop()
		delete(m.running, id)
	}
}

// Reload reads the source once and returns the ids of the running subscriptions.
func (m *Manager) Reload(ctx context.Context) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running == nil {
		m.running = map[string]*running{}
	}
	entries, err := m.Source.List(ctx)
	if err != nil {
		// Retain the references until a complete snapshot can confirm which notes disappeared.
		for _, r := range m.running {
			r.stop()
		}
		if m.problems == nil {
			m.problems = map[string]store.Notice{}
		}
		if _, reported := m.problems["source"]; !reported {
			n := store.Notice{Kind: "subscription_paused", Subject: "source", Detail: fmt.Sprintf("subscription source unavailable: %v", err)}
			m.notice(ctx, n)
			m.problems["source"] = n
		}
		return nil
	}
	wanted, problems, paused := m.load(ctx, entries)

	// Report each problem once, until it changes or goes away.
	for _, ref := range sortedKeys(problems) {
		if m.problems[ref] != problems[ref] {
			m.notice(ctx, problems[ref])
		}
	}
	for _, id := range sortedKeys(paused) {
		if m.paused[id] != paused[id] {
			m.notice(ctx, paused[id])
		}
	}
	m.problems, m.paused = problems, paused

	for id, r := range m.running {
		if _, ok := wanted[id]; ok {
			continue
		}
		r.stop()
		delete(m.running, id)
		if _, ok := paused[id]; ok {
			continue
		}
		if err := m.Store.DeleteCursor(ctx, r.sub.Identity, r.sub.ID); err != nil {
			m.Log.Error("cannot clear cursor", "subscription", id, "error", err)
		}
		if _, bad := problems[r.sub.Identity+":"+r.ref]; !bad {
			m.notice(ctx, store.Notice{Identity: r.sub.Identity, Kind: "subscription_dropped", Subject: r.ref, Detail: r.sub.ID + " is gone or disabled; dropped"})
		}
	}

	for id, w := range wanted {
		if r, ok := m.running[id]; ok {
			if r.worker != nil && r.sub == w.sub {
				r.ref = w.ref
				continue
			}
			r.stop()
		}
		w.worker = StartWorker(w.sub, m.Tick, m.Poll, m.Backoff, m.Log)
		m.running[id] = w
	}
	return sortedKeys(m.running)
}

func (m *Manager) load(ctx context.Context, entries []subscription.Entry) (wanted map[string]*running, problems, paused map[string]store.Notice) {
	wanted, problems, paused = map[string]*running{}, map[string]store.Notice{}, map[string]store.Notice{}
	var valid []*running
	count := map[string]int{}
	for _, e := range entries {
		key := e.Identity + ":" + e.Ref
		problem := func(err error) {
			problems[key] = store.Notice{Identity: e.Identity, Kind: "subscription_invalid", Subject: e.Ref, Detail: err.Error()}
		}
		if err := subscription.ValidateIdentity(e.Identity); err != nil {
			problem(err)
			continue
		}
		if e.Err != nil {
			problem(e.Err)
			continue
		}
		sub, err := subscription.FromMap(e.Fields, m.FilterKeys)
		sub.Identity = e.Identity
		switch {
		case errors.Is(err, subscription.ErrDisabled):
		case err != nil:
			problem(err)
		default:
			valid = append(valid, &running{ref: e.Ref, sub: sub})
			count[sub.Key()]++
		}
	}
	for _, r := range valid {
		switch {
		case count[r.sub.Key()] > 1:
			problems[r.sub.Identity+":"+r.ref] = store.Notice{Identity: r.sub.Identity, Kind: "subscription_invalid", Subject: r.ref, Detail: "duplicate id " + r.sub.ID}
		case m.Check != nil:
			if err := m.Check(ctx, r.sub); err != nil {
				paused[r.sub.Key()] = store.Notice{Identity: r.sub.Identity, Kind: "subscription_paused", Subject: r.sub.ID, Detail: err.Error()}
				continue
			}
			fallthrough
		default:
			wanted[r.sub.Key()] = r
		}
	}
	return
}

func (m *Manager) notice(ctx context.Context, n store.Notice) {
	if err := m.Store.Notice(ctx, n.Identity, n.Kind, n.Subject, n.Detail); err != nil {
		m.Log.Error("cannot record notice", "kind", n.Kind, "subject", n.Subject, "error", err)
	}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
