// Package fakepubsub is an in-memory Google Cloud Pub/Sub REST server for tests.
package fakepubsub

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/progamesigner/gna/internal/pubsub"
)

type queued struct {
	ackID     string
	messageID string
	data      string
}

// Server simulates the Cloud Pub/Sub REST pull and acknowledge endpoints.
type Server struct {
	*httptest.Server
	// PollWait is how long a Pull request waits for a message before returning empty.
	PollWait time.Duration

	mu         sync.Mutex
	seq        int
	queue      []queued
	inFlight   map[string]queued
	acked      int
	pullStatus int
	pullCalls  int
	notify     chan struct{}
}

func New(t testing.TB) *Server {
	s := &Server{
		PollWait: 50 * time.Millisecond,
		inFlight: map[string]queued{},
		notify:   make(chan struct{}, 1),
	}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.Close)
	return s
}

func (s *Server) Client() *pubsub.Client {
	return &pubsub.Client{
		BaseURL:     s.URL,
		HTTP:        s.Server.Client(),
		TokenSource: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "fake-pubsub-token"}),
		MaxMessages: 100,
	}
}

// PublishGmail enqueues a standard Gmail watch notification.
func (s *Server) PublishGmail(email string, historyID int64) {
	raw, _ := json.Marshal(map[string]any{"emailAddress": email, "historyId": historyID})
	s.PublishRaw(raw)
}

// PublishRaw enqueues raw bytes as a Pub/Sub message payload.
func (s *Server) PublishRaw(raw []byte) {
	s.mu.Lock()
	s.seq++
	s.queue = append(s.queue, queued{
		ackID:     fmt.Sprintf("ack-%d", s.seq),
		messageID: fmt.Sprintf("msg-%d", s.seq),
		data:      base64.StdEncoding.EncodeToString(raw),
	})
	select {
	case s.notify <- struct{}{}:
	default:
	}
	s.mu.Unlock()
}

// FailPull makes Pull return status until status is 0.
func (s *Server) FailPull(status int) {
	s.mu.Lock()
	s.pullStatus = status
	s.mu.Unlock()
}

func (s *Server) AckedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acked
}

func (s *Server) PullCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pullCalls
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":pull"):
		s.handlePull(w, r)
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":acknowledge"):
		s.handleAck(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) handlePull(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body) // or the server does not notice a client that hangs up
	s.mu.Lock()
	s.pullCalls++
	if s.pullStatus != 0 {
		code := s.pullStatus
		s.mu.Unlock()
		writeJSON(w, code, map[string]any{"error": map[string]any{"code": code, "message": "pull failed"}})
		return
	}
	batch := s.drainLocked()
	wait := s.PollWait
	s.mu.Unlock()

	if len(batch) == 0 && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			return
		case <-s.notify:
			s.mu.Lock()
			batch = s.drainLocked()
			s.mu.Unlock()
		case <-timer.C:
		}
	}

	var received []map[string]any
	for _, m := range batch {
		received = append(received, map[string]any{
			"ackId": m.ackID,
			"message": map[string]any{
				"data":        m.data,
				"messageId":   m.messageID,
				"publishTime": time.Now().UTC().Format(time.RFC3339),
			},
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"receivedMessages": received})
}

func (s *Server) drainLocked() []queued {
	if len(s.queue) == 0 {
		return nil
	}
	batch := s.queue
	s.queue = nil
	for _, m := range batch {
		s.inFlight[m.ackID] = m
	}
	return batch
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AckIDs []string `json:"ackIds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "bad json"})
		return
	}
	s.mu.Lock()
	for _, id := range body.AckIDs {
		if _, ok := s.inFlight[id]; ok {
			delete(s.inFlight, id)
			s.acked++
		}
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// ServiceAccountJSON generates an ephemeral test service account JSON key in memory.
func ServiceAccountJSON(t testing.TB, email string) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	raw, err := json.Marshal(map[string]any{
		"type":         "service_account",
		"project_id":   "test-proj",
		"client_email": email,
		"private_key":  string(pemBytes),
		"token_uri":    "https://oauth2.googleapis.com/token",
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
