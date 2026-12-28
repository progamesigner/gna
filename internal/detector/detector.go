// Package detector runs one level-triggered tick for one subscription: ask its source
// what changed since the stored cursor, record new items as events, then hand pending
// events to the sink. A push notification only makes a tick happen sooner.
package detector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/subscription"
)

// Sink receives events, e.g. Huginn's trigger endpoint. Delivery must be idempotent
// on the event's IdempotencyKey.
type Sink interface {
	Deliver(context.Context, store.Event) error
}

// ErrUnavailable marks a delivery error that would meet the sink's other events too.
var ErrUnavailable = errors.New("sink unavailable")

// deliverFor is the default for Detector.DeliverFor.
const deliverFor = time.Minute

// Trigger says what started a tick: a periodic fallback poll or a push notification hint.
type Trigger string

const (
	TriggerPoll Trigger = "poll"
	TriggerHint Trigger = "hint"
)

type triggerKey struct{}

// WithTrigger tags ctx with the reason a tick is running.
func WithTrigger(ctx context.Context, t Trigger) context.Context {
	return context.WithValue(ctx, triggerKey{}, t)
}

// TriggerFromContext returns the tick trigger in ctx, defaulting to TriggerPoll.
func TriggerFromContext(ctx context.Context) Trigger {
	if t, ok := ctx.Value(triggerKey{}).(Trigger); ok && t != "" {
		return t
	}
	return TriggerPoll
}

type Detector struct {
	Sources map[string]source.Source
	Store   *store.Store
	// Sink returns the sink for exactly this identity and trigger, or nil for Shadow
	// mode: events are recorded and logged, never sent. It is read on every tick, so
	// turning a sink on or off needs no restart.
	Sink func(ctx context.Context, identity, trigger string) (Sink, error)
	// PushActive reports whether push notifications are configured for sub. When true,
	// newly recorded items on a periodic fallback poll count as reconciliation catch-ups.
	PushActive func(ctx context.Context, sub subscription.Subscription) (bool, error)
	// DeliverFor limits how long a tick starts deliveries for one trigger; zero means a minute.
	DeliverFor time.Duration
	Log        *slog.Logger
}

type Outcome struct {
	Baseline bool
	Events   int
}

func (d *Detector) Tick(ctx context.Context, sub subscription.Subscription) (Outcome, error) {
	src, ok := d.Sources[sub.Source]
	if !ok {
		return Outcome{}, fmt.Errorf("unknown source %s", sub.Source)
	}
	sinks := d.sinks()
	sink, err := sinks(ctx, sub.Identity, sub.Trigger)
	if err != nil {
		return Outcome{}, fmt.Errorf("load sink: %w", err)
	}
	// Deferred: a slow sink never delays the read, and a failed read never skips delivery.
	defer d.deliverPending(ctx, sinks, sub)

	cursor, err := d.cursor(ctx, sub)
	if err != nil {
		return Outcome{}, err
	}
	res, err := src.Observe(ctx, sub, cursor)
	if err != nil {
		return Outcome{}, err
	}
	if res.Baseline {
		return Outcome{Baseline: true}, d.Store.PutCursor(ctx, sub, res.Version, time.Now())
	}
	fallback := false
	if TriggerFromContext(ctx) == TriggerPoll && d.PushActive != nil {
		active, err := d.PushActive(ctx, sub)
		if err != nil {
			return Outcome{}, fmt.Errorf("check push mode: %w", err)
		}
		fallback = active
	}
	var events []store.Event
	if fallback {
		events, err = d.Store.RecordFallback(ctx, sub, res.Changes, res.Version, time.Now(), status(sink), res.Losses...)
	} else {
		events, err = d.Store.Record(ctx, sub, res.Changes, res.Version, time.Now(), status(sink), res.Losses...)
	}
	if err != nil {
		return Outcome{}, err
	}
	for _, n := range res.Notices {
		if err := d.Store.Notice(ctx, n); err != nil {
			d.Log.Error("cannot record notice", "kind", n.Kind, "subscription", sub.Key(), "error", err)
		}
	}
	// The Shadow record: the event row plus one structured log line.
	for _, e := range events {
		d.Log.Info("detected",
			"identity", e.Identity, "subscription", e.Subscription, "source", e.Source, "account", e.Account,
			"object_id", e.ObjectID, "item_ids", e.ItemIDs, "position", e.Position, "status", e.Status)
	}
	return Outcome{Events: len(events)}, nil
}

// Preview is what one tick would do, without moving the cursor or sending anything.
type Preview struct {
	Baseline bool
	Position string
	// Events would be recorded with status shadow, or pending when their pair has a sink.
	Events []store.Event
}

// DryRun reads the source like Tick and returns the events it would record. The
// cursor, the reported items, the events and the sink are left alone.
func (d *Detector) DryRun(ctx context.Context, sub subscription.Subscription) (Preview, error) {
	src, ok := d.Sources[sub.Source]
	if !ok {
		return Preview{}, fmt.Errorf("unknown source %s", sub.Source)
	}
	sink, err := d.sinks()(ctx, sub.Identity, sub.Trigger)
	if err != nil {
		return Preview{}, fmt.Errorf("load sink: %w", err)
	}
	cursor, err := d.cursor(ctx, sub)
	if err != nil {
		return Preview{}, err
	}
	res, err := src.Observe(ctx, sub, cursor)
	if err != nil || res.Baseline {
		return Preview{Baseline: res.Baseline, Position: res.Version}, err
	}
	events, err := d.Store.Preview(ctx, sub, res.Changes, res.Version, status(sink))
	return Preview{Position: res.Version, Events: events}, err
}

// cursor returns the subscription's cursor, or nil when there is none for its current spec.
func (d *Detector) cursor(ctx context.Context, sub subscription.Subscription) (*store.Cursor, error) {
	cursor, err := d.Store.Cursor(ctx, sub.ID)
	if err != nil || !cursor.Matches(sub) {
		return nil, err
	}
	return cursor, nil
}

func status(sink Sink) string {
	if sink == nil {
		return store.StatusShadow
	}
	return store.StatusPending
}

type sinkFunc func(ctx context.Context, identity, trigger string) (Sink, error)

// sinks looks each identity and trigger up once per tick.
func (d *Detector) sinks() sinkFunc {
	seen := map[[2]string]Sink{}
	return func(ctx context.Context, identity, trigger string) (Sink, error) {
		key := [2]string{identity, trigger}
		if s, ok := seen[key]; ok || d.Sink == nil {
			return s, nil
		}
		s, err := d.Sink(ctx, identity, trigger)
		if err == nil {
			seen[key] = s
		}
		return s, err
	}
}

// Each pending event goes to the sink of the trigger it was recorded for. Delivery
// failures never block detection; the event stays pending for the next tick. After a
// sink is unavailable or gives no answer at all, its other events wait too instead of
// failing in turn. The next poll waits for this, so each trigger stops after DeliverFor.
func (d *Detector) deliverPending(ctx context.Context, sinks sinkFunc, sub subscription.Subscription) {
	if ctx.Err() != nil {
		return
	}
	events, err := d.Store.PendingEvents(ctx, sub.ID)
	if err != nil {
		d.Log.Warn("cannot read pending events", "subscription", sub.Key(), "error", err)
		return
	}
	stop := map[string]time.Time{} // when each trigger's turn ends, once it began
	for _, e := range events {
		end, began := stop[e.Trigger]
		if began && !time.Now().Before(end) {
			continue
		}
		sink, err := sinks(ctx, e.Identity, e.Trigger)
		if err != nil || sink == nil {
			if err != nil {
				d.Log.Warn("cannot load sink", "event", e.ID, "trigger", e.Trigger, "error", err)
			}
			continue
		}
		if pending, err := d.Store.Pending(ctx, e.ID); err != nil || !pending {
			if err != nil {
				d.Log.Warn("cannot read event", "event", e.ID, "error", err)
			}
			continue
		}
		if !began {
			stop[e.Trigger] = time.Now().Add(cmp.Or(d.DeliverFor, deliverFor))
		}
		if err := sink.Deliver(ctx, e); err != nil {
			d.Log.Warn("delivery failed", "event", e.ID, "error", err)
			var noAnswer net.Error
			if errors.As(err, &noAnswer) || errors.Is(err, ErrUnavailable) {
				stop[e.Trigger] = time.Time{}
			}
			err = d.Store.MarkFailed(ctx, e.ID, err)
		} else {
			err = d.Store.MarkDelivered(ctx, e.ID)
		}
		if err != nil {
			d.Log.Warn("cannot update event", "event", e.ID, "error", err)
		}
	}
}
