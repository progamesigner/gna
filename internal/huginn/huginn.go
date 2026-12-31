// Package huginn sends events to Huginn's POST /v1/triggers/{name} with a bearer token
// and an Idempotency-Key, so a retried delivery is accepted once. Huginn is one sink;
// Gná's events do not depend on it.
package huginn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/store"
)

// Kind is the sink kind `gna sink set huginn` stores.
const Kind = "huginn"

type Sink struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

func (s *Sink) String() string { return "huginn.Sink{" + s.BaseURL + "}" }

// FromStore reads the sink `gna sink set huginn` stored for exactly this identity and
// trigger, on every call. With none it returns nil, which keeps Shadow mode.
func FromStore(db *store.Store, hc *http.Client) func(ctx context.Context, identity, trigger string) (detector.Sink, error) {
	return func(ctx context.Context, identity, trigger string) (detector.Sink, error) {
		k, token, err := db.SinkToken(ctx, identity, trigger)
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if k.Kind != Kind {
			return nil, fmt.Errorf("sink %s:%s is %s, not %s", identity, trigger, k.Kind, Kind)
		}
		return &Sink{BaseURL: k.BaseURL, Token: token, HTTP: hc}, nil
	}
}

type Payload struct {
	Prompt      string            `json:"prompt"`
	Correlation map[string]string `json:"correlation"`
	Context     Context           `json:"context"`
}

type Context struct {
	Identity     string   `json:"identity"`
	Source       string   `json:"source"`
	Subscription string   `json:"subscription"`
	Account      string   `json:"account"`
	ObjectID     string   `json:"object_id"`
	ItemIDs      []string `json:"item_ids"`
	Version      string   `json:"version"`
	// Sender and Subject are untrusted text from the mail; the prompt never repeats them.
	Sender    string `json:"sender"`
	Subject   string `json:"subject"`
	AutoReply string `json:"auto_reply"`
	// ReceivedAt is null when unknown.
	ReceivedAt *time.Time `json:"received_at"`
}

func PayloadFor(e store.Event) Payload {
	var received *time.Time
	if !e.ReceivedAt.IsZero() {
		at := e.ReceivedAt.UTC()
		received = &at
	}
	return Payload{
		Prompt: fmt.Sprintf("%s: %d new item(s) in %s for %s (subscription %s).",
			e.Source, len(e.ItemIDs), e.ObjectID, e.Account, e.Subscription),
		Correlation: map[string]string{"identity": e.Identity, "source": e.Source, "object_id": e.ObjectID},
		Context: Context{
			Identity:     e.Identity,
			Source:       e.Source,
			Subscription: e.Subscription,
			Account:      e.Account,
			ObjectID:     e.ObjectID,
			ItemIDs:      e.ItemIDs,
			Version:      e.Position,
			Sender:       e.Sender,
			Subject:      e.Subject,
			AutoReply:    e.AutoReply,
			ReceivedAt:   received,
		},
	}
}

func (s *Sink) Deliver(ctx context.Context, e store.Event) error {
	body, err := json.Marshal(PayloadFor(e))
	if err != nil {
		return err
	}
	u := strings.TrimSuffix(s.BaseURL, "/") + "/v1/triggers/" + url.PathEscape(e.Trigger)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.Token)
	req.Header.Set("Idempotency-Key", e.IdempotencyKey)
	client := s.HTTP
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	direct := *client // a followed redirect would turn the POST into a GET
	direct.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := direct.Do(req)
	if err != nil {
		return fmt.Errorf("huginn: %w", err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	switch res.StatusCode {
	case http.StatusAccepted:
		return nil
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound, // fixing the sink or trigger helps
		http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return fmt.Errorf("huginn: HTTP %d: %w", res.StatusCode, detector.ErrUnavailable)
	}
	if res.StatusCode >= 400 && res.StatusCode < 500 && res.StatusCode != http.StatusRequestTimeout {
		return fmt.Errorf("huginn: HTTP %d: %w", res.StatusCode, detector.ErrPermanent)
	}
	return fmt.Errorf("huginn: HTTP %d", res.StatusCode)
}
