package watch

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Manager reconciles the active subscriptions in the database with running workers on
// every reload.
//
// A subscription that is no longer active (disabled, archived) stops; the store already
// cleared its cursor when it left active. An active one that cannot run right now (no
// active connector, missing scope, a spec this build cannot read) is paused: its cursor
// stays, so it catches up once the problem is fixed, and it leaves one notice. If the
// database cannot be read, every worker keeps running as it was.
type Manager struct {
	// FilterKeys maps each source kind to its spec's filter key, e.g. "gmail" to "label".
	FilterKeys map[string]string
	// Check says why sub cannot run now, or nil when it can. store.ErrUnreadable means it
	// cannot tell, so nothing stops or starts.
	Check func(context.Context, subscription.Subscription) error
	// Cause names the outage cause behind an error, or "" for none in particular.
	Cause   func(error) string
	Store   *store.Store
	Tick    TickFunc
	Poll    time.Duration
	Backoff Backoff
	Log     *slog.Logger

	mu      sync.Mutex
	running map[string]*running
	paused  map[string]store.Notice
	// watching is false until the first reload has looked for time without polls.
	watching bool
}

type running struct {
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
func (m *Manager) Hint(identity, slug string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.running[identity+":"+slug]
	if ok && r.worker != nil {
		r.worker.Hint()
		return true
	}
	return false
}

func (m *Manager) Worker(identity, slug string) *Worker {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.running[identity+":"+slug]; ok {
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

// Reload reads the active subscriptions once and returns the keys of the running ones.
func (m *Manager) Reload(ctx context.Context) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.running == nil {
		m.running = map[string]*running{}
	}
	p, err := m.Plan(ctx)
	if err != nil {
		m.Log.Error("cannot read subscriptions; workers keep running", "error", err)
		return sortedKeys(m.running)
	}
	// Report each pause once, until it changes or goes away.
	for _, key := range sortedKeys(p.paused) {
		if m.paused[key] != p.paused[key] {
			m.notice(ctx, p.paused[key])
		}
	}
	m.paused = p.paused
	m.recordStalls(ctx, p)

	for key, r := range m.running {
		if _, ok := p.wanted[key]; !ok {
			r.stop()
			delete(m.running, key)
		}
	}
	for key, sub := range p.wanted {
		if r, ok := m.running[key]; ok {
			if r.worker != nil && r.sub == sub {
				continue
			}
			r.stop()
		}
		m.running[key] = &running{sub: sub, worker: StartWorker(sub, m.Tick, m.Poll, m.Backoff, m.Log)}
	}
	return sortedKeys(m.running)
}

// Plan is what one reload would run, and why the rest would not.
type Plan struct {
	wanted map[string]subscription.Subscription
	paused map[string]store.Notice
	// stopped holds the error behind each pause.
	stopped map[string]error
}

// Running lists the subscriptions that would run, by key.
func (p Plan) Running() []subscription.Subscription {
	var out []subscription.Subscription
	for _, k := range sortedKeys(p.wanted) {
		out = append(out, p.wanted[k])
	}
	return out
}

// Paused maps the key of each active subscription that cannot run to its notice.
func (p Plan) Paused() map[string]store.Notice { return p.paused }

// Plan reads the active subscriptions and checks each one, starting nothing and
// recording nothing.
func (m *Manager) Plan(ctx context.Context) (Plan, error) {
	records, err := m.Store.Subscriptions(ctx, "", subscription.StatusActive)
	if err != nil {
		return Plan{}, err
	}
	p := Plan{wanted: map[string]subscription.Subscription{}, paused: map[string]store.Notice{}, stopped: map[string]error{}}
	for _, r := range records {
		key := r.Identity + ":" + r.Slug
		pause := func(err error) {
			p.paused[key] = store.Notice{Kind: store.NoticeSubscriptionPaused, SubscriptionID: r.ID, Detail: err.Error()}
			p.stopped[key] = err
		}
		filterKey, err := subscription.FilterKey(m.FilterKeys, r.Source)
		if err != nil {
			pause(err)
			continue
		}
		sub, err := r.Subscription(filterKey)
		if err != nil {
			pause(err)
			continue
		}
		if m.Check != nil {
			err := m.Check(ctx, sub)
			if errors.Is(err, store.ErrUnreadable) {
				return Plan{}, err
			}
			if err != nil {
				pause(err)
				continue
			}
		}
		p.wanted[key] = sub
	}
	return p, nil
}

// recordStalls lets the store open an outage for every active subscription that has gone
// too long without a successful poll. The first time, what is overdue already was so
// before this process could poll it.
func (m *Manager) recordStalls(ctx context.Context, p Plan) {
	now := time.Now()
	stall := func(key string, id int64, cause, detail string) {
		if err := m.Store.Stall(ctx, id, cause, detail, now); err != nil {
			m.Log.Error("cannot record outage", "subscription", key, "cause", cause, "error", err)
		}
	}
	why := func(err error, fallback string) string {
		if m.Cause != nil {
			if cause := m.Cause(err); cause != "" {
				return cause
			}
		}
		return fallback
	}
	for _, key := range sortedKeys(p.wanted) {
		var failure error
		if r, ok := m.running[key]; ok && r.worker != nil {
			failure = r.worker.Failure()
		}
		if failure == nil {
			stall(key, p.wanted[key].ID, store.CauseNoPoll, "")
		} else {
			stall(key, p.wanted[key].ID, why(failure, store.CauseReadFailed), failure.Error())
		}
	}
	for _, key := range sortedKeys(p.stopped) {
		id, err := p.paused[key].SubscriptionID, p.stopped[key]
		if !m.watching {
			stall(key, id, store.CauseNoPoll, "")
		}
		stall(key, id, why(err, store.CausePaused), err.Error())
	}
	m.watching = true
}

func (m *Manager) notice(ctx context.Context, n store.Notice) {
	if err := m.Store.Notice(ctx, n); err != nil {
		m.Log.Error("cannot record notice", "kind", n.Kind, "subscription_id", n.SubscriptionID, "error", err)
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
