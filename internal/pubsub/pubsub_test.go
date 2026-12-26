package pubsub_test

import (
	"context"
	"encoding/base64"
	"slices"
	"sync"
	"testing"
	"time"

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
	if err := pubsub.Validate(good); err != nil {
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
		hid     string
	}{
		{`{"emailAddress":"ME@Example.COM","historyId":12345}`, "me@example.com", "12345"},
		{`{"emailAddress":"me@example.com","historyId":"67890"}`, "me@example.com", "67890"},
	} {
		n, err := pubsub.DecodeNotification(encode(tc.payload))
		if err != nil || n.EmailAddress != tc.email || n.HistoryID != tc.hid {
			t.Fatalf("%s -> %+v, %v", tc.payload, n, err)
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
