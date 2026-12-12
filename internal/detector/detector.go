// Package detector runs one level-triggered tick for one subscription: ask its source
// what changed since the stored cursor, record new items as events, then hand pending
// events to the sink. A push notification only makes a tick happen sooner.
package detector

import (
	"context"
	"fmt"
	"log/slog"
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

type Detector struct {
	Sources map[string]source.Source
	Store   *store.Store
	// Sink returns the configured sink, or nil for Shadow mode: events are recorded
	// and logged, never sent. It is read on every tick, so turning a sink on or off
	// needs no restart.
	Sink func(context.Context) (Sink, error)
	Log  *slog.Logger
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
	var sink Sink
	if d.Sink != nil {
		var err error
		if sink, err = d.Sink(ctx); err != nil {
			return Outcome{}, fmt.Errorf("load sink: %w", err)
		}
	}
	d.deliverPending(ctx, sink, sub)

	cursor, err := d.Store.Cursor(ctx, sub.Identity, sub.ID)
	if err != nil {
		return Outcome{}, err
	}
	if !cursor.Matches(sub) {
		cursor = nil
	}
	res, err := src.Observe(ctx, sub, cursor)
	if err != nil {
		return Outcome{}, err
	}
	if res.Baseline {
		return Outcome{Baseline: true}, d.Store.PutCursor(ctx, sub, res.Version, time.Now())
	}
	status := store.StatusShadow
	if sink != nil {
		status = store.StatusPending
	}
	events, err := d.Store.Record(ctx, sub, res.Changes, res.Version, time.Now(), status)
	if err != nil {
		return Outcome{}, err
	}
	// The Shadow record: the event row plus one structured log line.
	for _, e := range events {
		d.Log.Info("detected",
			"identity", e.Identity, "subscription", e.SubscriptionID, "source", e.Source, "account", e.Account,
			"object_id", e.ObjectID, "item_ids", e.ItemIDs, "version", e.Version, "status", e.Status)
	}
	d.deliverPending(ctx, sink, sub)
	return Outcome{Events: len(events)}, nil
}

// Delivery failures never block detection; the event stays pending for the next tick.
func (d *Detector) deliverPending(ctx context.Context, sink Sink, sub subscription.Subscription) {
	if sink == nil {
		return
	}
	events, err := d.Store.PendingEvents(ctx, sub.Identity, sub.ID)
	if err != nil {
		d.Log.Warn("cannot read pending events", "subscription", sub.ID, "error", err)
		return
	}
	for _, e := range events {
		if err := sink.Deliver(ctx, e); err != nil {
			d.Log.Warn("delivery failed", "event", e.ID, "error", err)
			err = d.Store.MarkFailed(ctx, e.ID, err)
		} else {
			err = d.Store.MarkDelivered(ctx, e.ID)
		}
		if err != nil {
			d.Log.Warn("cannot update event", "event", e.ID, "error", err)
		}
	}
}
