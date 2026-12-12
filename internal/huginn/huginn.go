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

// CredentialName is where `gna sink set huginn` stores the sink's URL and token.
const CredentialName = "sink.huginn"

type Sink struct {
	BaseURL string       `json:"base_url"`
	Token   string       `json:"token"`
	HTTP    *http.Client `json:"-"`
}

func (s *Sink) String() string { return "huginn.Sink{" + s.BaseURL + "}" }

// FromStore reads the sink that `gna sink set huginn` stored, on every call; with none
// stored it returns nil, which keeps Shadow mode.
func FromStore(db *store.Store, hc *http.Client) func(context.Context) (detector.Sink, error) {
	return func(ctx context.Context) (detector.Sink, error) {
		var s Sink
		err := db.Credential(ctx, CredentialName, &s)
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		s.HTTP = hc
		return &s, nil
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
}

func PayloadFor(e store.Event) Payload {
	return Payload{
		Prompt: fmt.Sprintf("%s: %d new item(s) in %s for %s (subscription %s).",
			e.Source, len(e.ItemIDs), e.ObjectID, e.Account, e.SubscriptionID),
		Correlation: map[string]string{"identity": e.Identity, "source": e.Source, "object_id": e.ObjectID},
		Context: Context{
			Identity:     e.Identity,
			Source:       e.Source,
			Subscription: e.SubscriptionID,
			Account:      e.Account,
			ObjectID:     e.ObjectID,
			ItemIDs:      e.ItemIDs,
			Version:      e.Version,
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
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("huginn: %w", err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("huginn: HTTP %d", res.StatusCode)
	}
	return nil
}
