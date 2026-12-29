// Package pubsub pulls Gmail watch notifications from a Google Cloud Pub/Sub pull
// subscription and turns them into wake-up hints. Notifications are hints only: Gná
// still reads Gmail history from its durable cursor and keeps periodic fallback polling.
package pubsub

import (
	"cmp"
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/option"
	api "google.golang.org/api/pubsub/v1"
)

// CredentialName is where `gna gmail pubsub set` stores encrypted Pub/Sub settings.
const CredentialName = "gmail.pubsub"

// Config holds the Pub/Sub topic, pull subscription and service account JSON key.
type Config struct {
	Topic           string `json:"topic"`
	Subscription    string `json:"subscription"`
	CredentialsJSON string `json:"credentials_json"`
}

func ValidateTopic(topic string) error {
	return validateResource(topic, "topics", "topic")
}

func ValidateSubscription(sub string) error {
	return validateResource(sub, "subscriptions", "subscription")
}

func validateResource(name, kind, label string) error {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[2] != kind ||
		!validSegment(parts[1]) || !validSegment(parts[3]) {
		return fmt.Errorf("%s must be projects/<project>/%s/<name>", label, kind)
	}
	return nil
}

func validSegment(s string) bool {
	if len(s) == 0 || len(s) > 255 || strings.Contains(s, "..") {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.', r == '~', r == '+', r == '%':
		default:
			return false
		}
	}
	return true
}

// ValidateCredentials checks that raw is a Google Cloud service account JSON key with a
// parseable private key, and returns its client_email.
func ValidateCredentials(raw []byte) (string, error) {
	var meta struct {
		Type        string `json:"type"`
		ClientEmail string `json:"client_email"`
		PrivateKey  string `json:"private_key"`
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return "", errors.New("credentials must be valid JSON")
	}
	if meta.Type != "service_account" {
		return "", errors.New("credentials must be a Google Cloud service_account JSON key")
	}
	if strings.TrimSpace(meta.ClientEmail) == "" || strings.TrimSpace(meta.PrivateKey) == "" {
		return "", errors.New("service account JSON must include client_email and private_key")
	}
	if _, err := google.JWTConfigFromJSON(raw, api.PubsubScope); err != nil {
		return "", fmt.Errorf("invalid service account credentials: %w", err)
	}
	block, _ := pem.Decode([]byte(meta.PrivateKey))
	if block == nil {
		return "", errors.New("service account private_key is not valid PEM")
	}
	if _, err := x509.ParsePKCS8PrivateKey(block.Bytes); err != nil {
		if _, pkcs1Err := x509.ParsePKCS1PrivateKey(block.Bytes); pkcs1Err != nil {
			return "", errors.New("service account private_key could not be parsed")
		}
	}
	return meta.ClientEmail, nil
}

// Validate checks every field of c without returning any secret value.
func Validate(c Config) error {
	if err := ValidateTopic(c.Topic); err != nil {
		return err
	}
	if err := ValidateSubscription(c.Subscription); err != nil {
		return err
	}
	_, err := ValidateCredentials([]byte(c.CredentialsJSON))
	return err
}

// ServiceAccountEmail returns the client_email from c's credentials JSON, or "".
func ServiceAccountEmail(c Config) string {
	var meta struct {
		ClientEmail string `json:"client_email"`
	}
	if json.Unmarshal([]byte(c.CredentialsJSON), &meta) != nil {
		return ""
	}
	return meta.ClientEmail
}

// Notification is the decoded payload Gmail publishes to Cloud Pub/Sub.
type Notification struct {
	EmailAddress string
	HistoryID    string
}

// DecodeNotification decodes a base64-encoded Gmail Pub/Sub message payload.
func DecodeNotification(encoded string) (Notification, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(encoded)
		if err != nil {
			return Notification{}, errors.New("invalid base64 payload")
		}
	}
	var body struct {
		EmailAddress string          `json:"emailAddress"`
		HistoryID    json.RawMessage `json:"historyId"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return Notification{}, errors.New("invalid JSON payload")
	}
	email := strings.ToLower(strings.TrimSpace(body.EmailAddress))
	if email == "" {
		return Notification{}, errors.New("missing emailAddress")
	}
	hid := strings.Trim(strings.TrimSpace(string(body.HistoryID)), `"`)
	return Notification{EmailAddress: email, HistoryID: hid}, nil
}

// defaultPullWait is longer than Pub/Sub is expected to hold a pull with no messages.
// Google only promises to answer within "a bounded amount of time".
const defaultPullWait = 90 * time.Second

// idlePulls is how many pulls in a row without an answer mean an idle mailbox and no longer
// a failure. They take less time than an outage does, so one error leaves no notice.
const idlePulls = 5

// errNoAnswer is a pull that got no answer in time. It says nothing about messages.
var errNoAnswer = errors.New("pubsub: no answer to the pull")

// A token request ignores cancellation, so this bounds how long stopping the pull loop waits.
const tokenTimeout = 10 * time.Second

// Client pulls and acknowledges messages on a Pub/Sub subscription via the REST API.
type Client struct {
	BaseURL     string
	HTTP        *http.Client
	TokenSource oauth2.TokenSource
	MaxMessages int64
	// PullWait is how long a pull may stay unanswered; 0 means defaultPullWait.
	PullWait time.Duration
}

// NewClient builds a Pub/Sub Client authenticated with cfg's service account key.
func NewClient(ctx context.Context, cfg Config, baseURL string, hc *http.Client) (*Client, error) {
	jwtCfg, err := google.JWTConfigFromJSON([]byte(cfg.CredentialsJSON), api.PubsubScope)
	if err != nil {
		return nil, err
	}
	var tokenHTTP http.Client
	if hc != nil {
		tokenHTTP = *hc
	}
	tokenHTTP.Timeout = tokenTimeout
	tokCtx := context.WithValue(ctx, oauth2.HTTPClient, &tokenHTTP)
	return &Client{
		BaseURL:     baseURL,
		HTTP:        hc,
		TokenSource: jwtCfg.TokenSource(tokCtx),
		MaxMessages: 100,
	}, nil
}

func (c *Client) service(ctx context.Context, timeout time.Duration) (*api.Service, error) {
	var hc http.Client
	if c.HTTP != nil {
		hc = *c.HTTP
	}
	hc.Timeout = timeout
	if c.TokenSource != nil {
		hc.Transport = &oauth2.Transport{Base: hc.Transport, Source: c.TokenSource}
	}
	opts := []option.ClientOption{option.WithHTTPClient(&hc)}
	if c.BaseURL != "" {
		opts = append(opts, option.WithEndpoint(strings.TrimRight(c.BaseURL, "/")+"/"))
	}
	return api.NewService(ctx, opts...)
}

// Pull returns the waiting messages, or errNoAnswer after PullWait.
func (c *Client) Pull(ctx context.Context, subscription string) ([]*api.ReceivedMessage, error) {
	svc, err := c.service(ctx, 0)
	if err != nil {
		return nil, err
	}
	maxMsgs := c.MaxMessages
	if maxMsgs <= 0 {
		maxMsgs = 100
	}
	pullCtx, cancel := context.WithTimeout(ctx, cmp.Or(c.PullWait, defaultPullWait))
	defer cancel()
	res, err := svc.Projects.Subscriptions.Pull(subscription, &api.PullRequest{MaxMessages: maxMsgs}).Context(pullCtx).Do()
	if err != nil {
		if ctx.Err() == nil && pullCtx.Err() != nil {
			return nil, errNoAnswer
		}
		return nil, err
	}
	return res.ReceivedMessages, nil
}

func (c *Client) Acknowledge(ctx context.Context, subscription string, ackIDs []string) error {
	if len(ackIDs) == 0 {
		return nil
	}
	var timeout time.Duration
	if c.HTTP != nil {
		timeout = c.HTTP.Timeout
	}
	svc, err := c.service(ctx, timeout)
	if err != nil {
		return err
	}
	_, err = svc.Projects.Subscriptions.Acknowledge(subscription, &api.AcknowledgeRequest{AckIds: ackIDs}).Context(ctx).Do()
	return err
}

// Runner manages a background Pub/Sub pull loop that tracks configuration reloads.
type Runner struct {
	NewClient    func(ctx context.Context, cfg Config) (*Client, error)
	BaseURL      string
	HTTP         *http.Client
	OnHint       func(email string) int
	Backoff      func(failures int) time.Duration
	MinEmptyWait time.Duration
	Log          *slog.Logger

	mu     sync.Mutex
	active *activePull

	healthMu sync.Mutex // not mu, which Reconcile holds while it waits for the loop
	health   Health
}

// Health is how pulling goes. Its zero value means that nothing is known yet.
type Health struct {
	WorkedAt time.Time // when Pub/Sub last answered a pull, zero if it has not yet
	// Set while pulls fail: when the first of them did, and why the last one did.
	FailingSince time.Time
	Err          error
}

func (r *Runner) Health() Health {
	r.healthMu.Lock()
	defer r.healthMu.Unlock()
	return r.health
}

func (r *Runner) record(err error) {
	r.healthMu.Lock()
	defer r.healthMu.Unlock()
	if err == nil {
		r.health = Health{WorkedAt: time.Now()}
		return
	}
	if r.health.Err == nil {
		r.health.FailingSince = time.Now()
	}
	r.health.Err = err
}

// forgetFailure ends a failure that nothing has confirmed for a while.
func (r *Runner) forgetFailure() {
	r.healthMu.Lock()
	r.health = Health{WorkedAt: r.health.WorkedAt}
	r.healthMu.Unlock()
}

type activePull struct {
	cfg    Config
	cancel context.CancelFunc
	done   chan struct{}
}

func (a *activePull) alive() bool {
	select {
	case <-a.done:
		return false
	default:
		return true
	}
}

func (a *activePull) stop() {
	a.cancel()
	<-a.done
}

// Reconcile starts, restarts or stops the pull loop so it matches cfg (nil disables it).
func (r *Runner) Reconcile(parent context.Context, cfg *Config) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if cfg == nil {
		if r.active != nil {
			r.active.stop()
			r.active = nil
		}
		return
	}
	if r.active != nil && r.active.cfg == *cfg && r.active.alive() {
		return
	}
	if r.active != nil {
		r.active.stop()
		if r.active.cfg != *cfg {
			r.healthMu.Lock()
			r.health = Health{}
			r.healthMu.Unlock()
		}
		r.active = nil
	}
	ctx, cancel := context.WithCancel(parent)
	ap := &activePull{cfg: *cfg, cancel: cancel, done: make(chan struct{})}
	r.active = ap
	go r.run(ctx, *cfg, ap.done)
}

// Stop halts any active pull loop and waits for it to exit.
func (r *Runner) Stop() {
	r.mu.Lock()
	ap := r.active
	r.active = nil
	r.mu.Unlock()
	if ap != nil {
		ap.stop()
	}
}

func (r *Runner) client(ctx context.Context, cfg Config) (*Client, error) {
	if r.NewClient != nil {
		return r.NewClient(ctx, cfg)
	}
	return NewClient(ctx, cfg, r.BaseURL, r.HTTP)
}

func (r *Runner) run(ctx context.Context, cfg Config, done chan struct{}) {
	defer close(done)
	client, err := r.client(ctx, cfg)
	if err != nil {
		r.Log.Error("cannot initialize pubsub client; fallback polling continues", "error", err)
		r.record(err)
		return
	}
	minWait := r.MinEmptyWait
	if minWait <= 0 {
		minWait = 200 * time.Millisecond
	}
	failures, unanswered := 0, 0
	for ctx.Err() == nil {
		start := time.Now()
		n, err := r.PullOnce(ctx, client, cfg.Subscription)
		if errors.Is(err, errNoAnswer) {
			failures = 0
			if unanswered++; unanswered >= idlePulls {
				r.forgetFailure()
			}
			continue
		}
		unanswered = 0
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.record(err)
			failures++
			delay := time.Second
			if r.Backoff != nil {
				delay = r.Backoff(failures)
			}
			var ackErr *ackError
			if errors.As(err, &ackErr) {
				r.Log.Warn("pubsub acknowledge failed; fallback polling continues",
					"count", ackErr.count, "failures", failures, "retry_in", delay, "error", ackErr.err)
			} else {
				r.Log.Warn("pubsub pull failed; fallback polling continues",
					"failures", failures, "retry_in", delay, "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			continue
		}
		r.record(nil)
		failures = 0
		if n == 0 {
			if wait := minWait - time.Since(start); wait > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(wait):
				}
			}
		}
	}
}

// PullOnce fetches one batch of Pub/Sub messages, coalesces hints per account, and acks
// every received message (including malformed ones so poison messages do not loop).
func (r *Runner) PullOnce(ctx context.Context, client *Client, subscription string) (int, error) {
	msgs, err := client.Pull(ctx, subscription)
	if err != nil {
		return 0, err
	}
	if len(msgs) == 0 {
		return 0, nil
	}
	var ackIDs []string
	seen := map[string]bool{}
	var accounts []string
	for _, rm := range msgs {
		if rm.AckId != "" {
			ackIDs = append(ackIDs, rm.AckId)
		}
		if rm.Message == nil {
			r.Log.Warn("ignoring pubsub message without body")
			continue
		}
		n, err := DecodeNotification(rm.Message.Data)
		if err != nil {
			r.Log.Warn("ignoring malformed pubsub message", "message_id", rm.Message.MessageId, "error", err)
			continue
		}
		if !seen[n.EmailAddress] {
			seen[n.EmailAddress] = true
			accounts = append(accounts, n.EmailAddress)
		}
	}
	hinted := 0
	if r.OnHint != nil {
		for _, email := range accounts {
			if n := r.OnHint(email); n > 0 {
				hinted += n
			} else {
				r.Log.Debug("ignoring pubsub hint for unmatched account")
			}
		}
	}
	if err := client.Acknowledge(ctx, subscription, ackIDs); err != nil {
		return hinted, &ackError{count: len(ackIDs), err: err}
	}
	return hinted, nil
}

type ackError struct {
	count int
	err   error
}

func (e *ackError) Error() string {
	return fmt.Sprintf("acknowledge %d message(s): %v", e.count, e.err)
}
func (e *ackError) Unwrap() error { return e.err }
