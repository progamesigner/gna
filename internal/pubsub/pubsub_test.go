package pubsub_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"

	"github.com/progamesigner/gna/internal/fakepubsub"
	"github.com/progamesigner/gna/internal/pubsub"
	"github.com/progamesigner/gna/internal/storetest"
)

func TestValidation(t *testing.T) {
	sa := fakepubsub.ServiceAccountJSON(t, "gna-pubsub@test-proj.iam.gserviceaccount.com")
	good := pubsub.Config{
		Topic:           "projects/test-proj/topics/gna-gmail",
		Subscription:    "projects/test-proj/subscriptions/gna-gmail-pull",
		CredentialsJSON: sa,
	}
	_, credErr := pubsub.ValidateCredentials([]byte(sa))
	if err := errors.Join(pubsub.ValidateTopic(good.Topic), pubsub.ValidateSubscription(good.Subscription), credErr); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	if email := pubsub.ServiceAccountEmail(good); email != "gna-pubsub@test-proj.iam.gserviceaccount.com" {
		t.Fatalf("email = %q", email)
	}
	for _, bad := range []string{"", "gna-gmail", "projects/p/subscriptions/s", "projects/../topics/t", "projects/p/topics/a b"} {
		if err := pubsub.ValidateTopic(bad); err == nil {
			t.Errorf("bad topic %q accepted", bad)
		}
	}
	for _, bad := range []string{"", "projects/p/topics/t", "projects/p/subscriptions/"} {
		if err := pubsub.ValidateSubscription(bad); err == nil {
			t.Errorf("bad subscription %q accepted", bad)
		}
	}
	for _, bad := range []string{"not json", `{"type":"authorized_user"}`, `{"type":"service_account","client_email":"a@b","private_key":"nope"}`} {
		if _, err := pubsub.ValidateCredentials([]byte(bad)); err == nil {
			t.Errorf("bad credentials %q accepted", bad)
		}
	}
}

func TestDecodeNotification(t *testing.T) {
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	for _, tc := range []struct {
		payload string
		email   string
	}{
		{`{"emailAddress":"ME@Example.COM","historyId":12345}`, "me@example.com"},
		{`{"emailAddress":"me@example.com","historyId":"67890"}`, "me@example.com"},
	} {
		email, err := pubsub.DecodeNotification(encode(tc.payload))
		if err != nil || email != tc.email {
			t.Fatalf("%s -> %s, %v", tc.payload, email, err)
		}
	}
	for _, bad := range []string{"!!!", encode("not-json"), encode(`{"historyId":1}`)} {
		if _, err := pubsub.DecodeNotification(bad); err == nil {
			t.Errorf("bad payload %q accepted", bad)
		}
	}
}

func TestRunnerCoalescesHintsAndAcksPoisonMessages(t *testing.T) {
	ps := fakepubsub.New(t)
	ps.PollWait = 5 * time.Millisecond

	var mu sync.Mutex
	var hinted []string
	r := &pubsub.Runner{
		OnHint: func(email string) int {
			mu.Lock()
			hinted = append(hinted, email)
			mu.Unlock()
			return 1
		},
		Log: storetest.Quiet,
	}

	ps.PublishGmail("ME@example.com", 1001)
	ps.PublishGmail("me@example.com", 1002)
	ps.PublishRaw([]byte("corrupt"))
	ps.PublishGmail("work@example.com", 2001)

	n, err := r.PullOnce(t.Context(), ps.Client(), "projects/p/subscriptions/s")
	if err != nil || n != 2 {
		t.Fatalf("PullOnce = %d, %v", n, err)
	}
	if !slices.Equal(hinted, []string{"me@example.com", "work@example.com"}) {
		t.Fatalf("hinted = %v", hinted)
	}
	if ps.AckedCount() != 4 {
		t.Fatalf("acked = %d, want 4 (including poison message)", ps.AckedCount())
	}
}

func TestRunnerLoopRecoversFromErrorsAndReloads(t *testing.T) {
	ps := fakepubsub.New(t)
	ps.PollWait = 10 * time.Millisecond
	ps.FailPull(503)

	hints := make(chan string, 10)
	r := &pubsub.Runner{
		NewClient:    func(context.Context, pubsub.Config) (*pubsub.Client, error) { return ps.Client(), nil },
		OnHint:       func(email string) int { hints <- email; return 1 },
		Backoff:      func(int) time.Duration { return 5 * time.Millisecond },
		MinEmptyWait: 5 * time.Millisecond,
		Log:          storetest.Quiet,
	}
	t.Cleanup(r.Stop)

	cfg := pubsub.Config{
		Topic:        "projects/p/topics/t",
		Subscription: "projects/p/subscriptions/s",
	}
	r.Reconcile(t.Context(), &cfg)

	deadline := time.Now().Add(2 * time.Second)
	for ps.PullCalls() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("pull loop did not retry after error")
		}
		time.Sleep(5 * time.Millisecond)
	}

	ps.FailPull(0)
	ps.PublishGmail("me@example.com", 1005)
	select {
	case got := <-hints:
		if got != "me@example.com" {
			t.Fatalf("got hint %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for hint after recovery")
	}

	// Stopping via Reconcile(nil) shuts down cleanly without hanging.
	r.Reconcile(t.Context(), nil)
	before := ps.PullCalls()
	time.Sleep(30 * time.Millisecond)
	if ps.PullCalls() > before+1 {
		t.Fatalf("pull loop kept running after stop: %d -> %d", before, ps.PullCalls())
	}
}

type replayMsg struct {
	messageID string
	data      string
}

// ackReplayServer fakes Pub/Sub pull/ack offline and replays unacked messages with new ack IDs.
type ackReplayServer struct {
	*httptest.Server
	mu           sync.Mutex
	seq          int
	queue        []replayMsg
	inFlight     map[string]replayMsg
	failAcks     int
	failedAckIDs []string
	ackedIDs     []string
	pullTimes    []time.Time
}

func newAckReplayServer(t *testing.T) *ackReplayServer {
	t.Helper()
	s := &ackReplayServer{inFlight: map[string]replayMsg{}}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":pull"):
			s.handlePull(w)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":acknowledge"):
			s.handleAck(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *ackReplayServer) client() *pubsub.Client {
	return &pubsub.Client{
		BaseURL:     s.URL,
		HTTP:        s.Server.Client(),
		TokenSource: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "fake-token"}),
	}
}

func (s *ackReplayServer) publishGmail(email string, historyID int64) {
	raw, _ := json.Marshal(map[string]any{"emailAddress": email, "historyId": historyID})
	s.mu.Lock()
	s.seq++
	s.queue = append(s.queue, replayMsg{
		messageID: fmt.Sprintf("msg-%d", s.seq),
		data:      base64.StdEncoding.EncodeToString(raw),
	})
	s.mu.Unlock()
}

func (s *ackReplayServer) setFailAcks(n int) {
	s.mu.Lock()
	s.failAcks = n
	s.mu.Unlock()
}

func (s *ackReplayServer) acked() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ackedIDs)
}

func (s *ackReplayServer) failedAcks() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.failedAckIDs)
}

func (s *ackReplayServer) pulls() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.pullTimes)
}

func (s *ackReplayServer) handlePull(w http.ResponseWriter) {
	s.mu.Lock()
	s.pullTimes = append(s.pullTimes, time.Now())
	batch := s.queue
	s.queue = nil
	var received []map[string]any
	for _, m := range batch {
		s.seq++
		ackID := fmt.Sprintf("ack-%d", s.seq)
		s.inFlight[ackID] = m
		received = append(received, map[string]any{
			"ackId": ackID,
			"message": map[string]any{
				"data":        m.data,
				"messageId":   m.messageID,
				"publishTime": time.Now().UTC().Format(time.RFC3339),
			},
		})
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"receivedMessages": received})
}

func (s *ackReplayServer) handleAck(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AckIDs []string `json:"ackIds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if s.failAcks > 0 {
		s.failAcks--
		s.failedAckIDs = append(s.failedAckIDs, body.AckIDs...)
		// Re-queue unacknowledged messages so the next pull replays them with new ack IDs.
		for _, id := range body.AckIDs {
			if m, ok := s.inFlight[id]; ok {
				delete(s.inFlight, id)
				s.queue = append(s.queue, m)
			}
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": 503, "message": "ack failed"}})
		return
	}
	for _, id := range body.AckIDs {
		if _, ok := s.inFlight[id]; ok {
			delete(s.inFlight, id)
			s.ackedIDs = append(s.ackedIDs, id)
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{})
}

func TestPullOnceReturnsAckErrorAfterDispatchingHints(t *testing.T) {
	srv := newAckReplayServer(t)
	srv.setFailAcks(1)
	srv.publishGmail("me@example.com", 1001)

	var hinted []string
	r := &pubsub.Runner{
		OnHint: func(email string) int {
			hinted = append(hinted, email)
			return 1
		},
		Log: storetest.Quiet,
	}

	n, err := r.PullOnce(t.Context(), srv.client(), "projects/p/subscriptions/s")
	if err == nil {
		t.Fatal("PullOnce err = nil on failed ack, want error")
	}
	if n != 1 || !slices.Equal(hinted, []string{"me@example.com"}) {
		t.Fatalf("PullOnce = %d, hinted = %v, want 1 and [me@example.com]", n, hinted)
	}
	failed := srv.failedAcks()
	if len(failed) != 1 {
		t.Fatalf("failed acks = %v, want 1", failed)
	}

	// Next pull replays the unacked notification with a new ack ID and succeeds.
	n, err = r.PullOnce(t.Context(), srv.client(), "projects/p/subscriptions/s")
	if err != nil || n != 1 {
		t.Fatalf("replay PullOnce = %d, %v, want 1, nil", n, err)
	}
	acked := srv.acked()
	if len(acked) != 1 || acked[0] == failed[0] {
		t.Fatalf("acked = %v, failed = %v, want one new ack ID", acked, failed)
	}
}

func TestRunnerBacksOffOnAckFailuresAndRecoversOnReplay(t *testing.T) {
	srv := newAckReplayServer(t)
	srv.setFailAcks(3)
	srv.publishGmail("me@example.com", 1001)

	var mu sync.Mutex
	var hinted []string
	var backoffCalls []int
	r := &pubsub.Runner{
		NewClient: func(context.Context, pubsub.Config) (*pubsub.Client, error) { return srv.client(), nil },
		OnHint: func(email string) int {
			mu.Lock()
			hinted = append(hinted, email)
			mu.Unlock()
			return 1
		},
		Backoff: func(failures int) time.Duration {
			mu.Lock()
			backoffCalls = append(backoffCalls, failures)
			mu.Unlock()
			return 30 * time.Millisecond * time.Duration(failures)
		},
		MinEmptyWait: 5 * time.Millisecond,
		Log:          storetest.Quiet,
	}
	t.Cleanup(r.Stop)

	cfg := pubsub.Config{
		Topic:        "projects/p/topics/t",
		Subscription: "projects/p/subscriptions/s",
	}
	r.Reconcile(t.Context(), &cfg)

	deadline := time.Now().Add(3 * time.Second)
	for len(srv.acked()) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for replayed ack to succeed")
		}
		time.Sleep(5 * time.Millisecond)
	}

	mu.Lock()
	gotBackoff := slices.Clone(backoffCalls)
	gotHinted := slices.Clone(hinted)
	mu.Unlock()
	if !slices.Equal(gotBackoff, []int{1, 2, 3}) {
		t.Fatalf("backoff failure counts = %v, want [1 2 3]", gotBackoff)
	}
	if len(gotHinted) < 1 || gotHinted[0] != "me@example.com" {
		t.Fatalf("hinted = %v, want me@example.com preserved on first pull", gotHinted)
	}
	failed := srv.failedAcks()
	acked := srv.acked()
	if len(failed) != 3 || slices.Contains(failed, acked[0]) {
		t.Fatalf("failed = %v, acked = %v, want 3 failed ack IDs and a distinct succeeded ack ID", failed, acked)
	}
	pulls := srv.pulls()
	if len(pulls) < 4 {
		t.Fatalf("pull count = %d, want at least 4", len(pulls))
	}
	// Backoff delays are 30ms + 60ms + 90ms = 180ms across the 3 failed acks.
	if elapsed := pulls[3].Sub(pulls[0]); elapsed < 150*time.Millisecond {
		t.Fatalf("elapsed across 3 failed acks = %v, want >= 150ms", elapsed)
	}

	// A later ack failure after recovery starts backoff back at failures=1.
	srv.setFailAcks(1)
	srv.publishGmail("work@example.com", 2001)
	deadline = time.Now().Add(3 * time.Second)
	for len(srv.acked()) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for second message ack")
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	gotBackoff = slices.Clone(backoffCalls)
	mu.Unlock()
	if !slices.Equal(gotBackoff, []int{1, 2, 3, 1}) {
		t.Fatalf("backoff failure counts after recovery = %v, want [1 2 3 1]", gotBackoff)
	}
}

func TestRunnerCancelsDuringAckBackoff(t *testing.T) {
	srv := newAckReplayServer(t)
	srv.setFailAcks(1)
	srv.publishGmail("me@example.com", 1001)

	inBackoff := make(chan struct{})
	var once sync.Once
	r := &pubsub.Runner{
		NewClient: func(context.Context, pubsub.Config) (*pubsub.Client, error) { return srv.client(), nil },
		OnHint:    func(string) int { return 1 },
		Backoff: func(int) time.Duration {
			once.Do(func() { close(inBackoff) })
			return time.Hour
		},
		MinEmptyWait: 5 * time.Millisecond,
		Log:          storetest.Quiet,
	}
	t.Cleanup(r.Stop)

	cfg := pubsub.Config{
		Topic:        "projects/p/topics/t",
		Subscription: "projects/p/subscriptions/s",
	}
	r.Reconcile(t.Context(), &cfg)

	select {
	case <-inBackoff:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting to enter ack backoff")
	}

	stopped := make(chan struct{})
	go func() {
		r.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Runner.Stop hung during ack backoff")
	}
}

func TestRunnerReconcileRestartsAfterClientInitFailure(t *testing.T) {
	ps := fakepubsub.New(t)
	ps.PollWait = 10 * time.Millisecond

	var calls atomic.Int32
	firstFailed := make(chan struct{})
	hints := make(chan string, 4)
	r := &pubsub.Runner{
		NewClient: func(context.Context, pubsub.Config) (*pubsub.Client, error) {
			if calls.Add(1) == 1 {
				close(firstFailed)
				return nil, errors.New("temporary client init error")
			}
			return ps.Client(), nil
		},
		OnHint:       func(email string) int { hints <- email; return 1 },
		Backoff:      func(int) time.Duration { return 5 * time.Millisecond },
		MinEmptyWait: 5 * time.Millisecond,
		Log:          storetest.Quiet,
	}
	t.Cleanup(r.Stop)

	cfg := pubsub.Config{
		Topic:        "projects/p/topics/t",
		Subscription: "projects/p/subscriptions/s",
	}
	r.Reconcile(t.Context(), &cfg)

	select {
	case <-firstFailed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first client init attempt")
	}

	ps.PublishGmail("me@example.com", 1009)

	// Reconciling with the exact same config must restart the exited pull loop.
	deadline := time.Now().Add(2 * time.Second)
	for {
		r.Reconcile(t.Context(), &cfg)
		select {
		case got := <-hints:
			if got != "me@example.com" {
				t.Fatalf("hint = %q, want me@example.com", got)
			}
			if calls.Load() < 2 {
				t.Fatalf("NewClient calls = %d, want >= 2", calls.Load())
			}
			return
		case <-time.After(10 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatalf("unchanged Reconcile did not restart dead pull loop (NewClient calls = %d)", calls.Load())
			}
		}
	}
}

// Settings that are removed while pulls fail must not date a later configuration's failure.
func TestRemovingTheConfigForgetsItsFailure(t *testing.T) {
	r := &pubsub.Runner{
		NewClient: func(context.Context, pubsub.Config) (*pubsub.Client, error) { return nil, errors.New("bad key") },
		Log:       storetest.Quiet,
	}
	r.Reconcile(t.Context(), &pubsub.Config{Subscription: "projects/p/subscriptions/s"})
	for start := time.Now(); r.Health().Err == nil; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("no failure recorded")
		}
	}
	r.Reconcile(t.Context(), nil)
	if h := r.Health(); h != (pubsub.Health{}) {
		t.Fatalf("health = %+v", h)
	}
}

// Pub/Sub answers an idle pull late or not at all, and neither is a failure.
func TestIdlePullIsNotAFailure(t *testing.T) {
	for name, tc := range map[string]struct{ answers, pullWait time.Duration }{
		"answers after the HTTP client's timeout": {150 * time.Millisecond, 0},
		"never answers": {time.Hour, 50 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			ps := fakepubsub.New(t)
			ps.PollWait = tc.answers
			c := ps.Client()
			c.HTTP = &http.Client{Timeout: 50 * time.Millisecond}
			c.PullWait = tc.pullWait
			r := &pubsub.Runner{
				NewClient:    func(context.Context, pubsub.Config) (*pubsub.Client, error) { return c, nil },
				MinEmptyWait: time.Millisecond,
				Log:          storetest.Quiet,
			}
			t.Cleanup(r.Stop)
			r.Reconcile(t.Context(), &pubsub.Config{Subscription: "projects/p/subscriptions/s"})
			for start := time.Now(); ps.PullCalls() < 3; time.Sleep(time.Millisecond) {
				if time.Since(start) > 5*time.Second {
					t.Fatal("stopped pulling")
				}
				if h := r.Health(); h.Err != nil {
					t.Fatalf("health = %+v", h)
				}
			}
		})
	}
}

type tokenFunc func() (*oauth2.Token, error)

func (f tokenFunc) Token() (*oauth2.Token, error) { return f() }

// Only the pull itself may go unanswered: these never reached the subscription.
func TestPullStillFailsWithoutATokenOrWhenStopped(t *testing.T) {
	ps := fakepubsub.New(t)
	ps.PollWait = time.Hour
	c := ps.Client()
	c.TokenSource = tokenFunc(func() (*oauth2.Token, error) { return nil, context.DeadlineExceeded })
	if _, err := c.Pull(t.Context(), "projects/p/subscriptions/s"); err == nil || strings.Contains(err.Error(), "no answer") {
		t.Fatal("a token timeout counted as an unanswered pull")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := ps.Client().Pull(ctx, "projects/p/subscriptions/s"); err == nil || strings.Contains(err.Error(), "no answer") {
		t.Fatal("a stopped pull counted as an unanswered one")
	}
}

// A pull without an answer neither ends a failure nor is one, but a row of them is an
// idle mailbox: one error must not count as a failure that lasts all night.
func TestUnansweredPullsDoNotHideAFailure(t *testing.T) {
	arrived := make(chan struct{}) // a pull reached the server, so the one before is over
	answers := make(chan int)      // its status, or 0 for no answer
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, ":pull") {
			return // not Gná: other programs may probe new local ports
		}
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case arrived <- struct{}{}:
		case <-r.Context().Done():
			return
		}
		select {
		case status := <-answers:
			if status == 0 {
				<-r.Context().Done()
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, "{}")
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	r := &pubsub.Runner{
		NewClient: func(context.Context, pubsub.Config) (*pubsub.Client, error) {
			return &pubsub.Client{BaseURL: srv.URL, HTTP: srv.Client(), PullWait: time.Second}, nil
		},
		Backoff:      func(int) time.Duration { return time.Millisecond },
		MinEmptyWait: time.Millisecond,
		Log:          storetest.Quiet,
	}
	t.Cleanup(r.Stop)
	r.Reconcile(t.Context(), &pubsub.Config{Subscription: "projects/p/subscriptions/s"})
	<-arrived
	// after answers pulls and returns the health once the last of them is over.
	after := func(statuses ...int) pubsub.Health {
		for _, status := range statuses {
			answers <- status
			<-arrived
		}
		return r.Health()
	}

	first := after(503)
	if first.Err == nil {
		t.Fatal("503 is not a failure")
	}
	if h := after(0, 503, 503, 0); h.Err == nil || !h.FailingSince.Equal(first.FailingSince) || !h.WorkedAt.IsZero() {
		t.Fatalf("an unanswered pull ended the failure: %+v", h)
	}
	worked := after(200)
	if worked.Err != nil || worked.WorkedAt.IsZero() {
		t.Fatalf("an answer did not end the failure: %+v", worked)
	}
	if h := after(503); h.Err == nil || !h.WorkedAt.Equal(worked.WorkedAt) {
		t.Fatalf("a failure forgot the last answer: %+v", h)
	}
	if h := after(0, 0, 0, 0, 0); h.Err != nil || !h.WorkedAt.Equal(worked.WorkedAt) {
		t.Fatalf("an idle mailbox still fails: %+v", h)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// A token request ignores cancellation, so its own timeout bounds how long Stop waits.
func TestTokenRequestTimesOutWithinTenSeconds(t *testing.T) {
	var left time.Duration
	hc := &http.Client{Timeout: time.Minute, Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if at, ok := r.Context().Deadline(); ok {
			left = time.Until(at)
		}
		return nil, errors.New("no token in this test")
	})}
	sa := fakepubsub.ServiceAccountJSON(t, "gna-pubsub@test-proj.iam.gserviceaccount.com")
	client, err := pubsub.NewClient(t.Context(), pubsub.Config{CredentialsJSON: sa}, "", hc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.TokenSource.Token(); err == nil {
		t.Fatal("token request succeeded")
	}
	if left <= 0 || left > 10*time.Second {
		t.Fatalf("token request may take %v, want at most 10s", left)
	}
	if hc.Timeout != time.Minute {
		t.Fatalf("the shared client's timeout became %v", hc.Timeout)
	}
}
