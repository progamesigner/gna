package gmail_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

const testTopic = "projects/test-proj/topics/gna-gmail"

func TestWatchKeeperRegistersRenewsAndTracksLabels(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		fg := fakegmail.New(t)
		ctx := t.Context()

		c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{gmail.ScopeMetadata}, map[string]string{"refresh_token": "r"})
		if err != nil {
			t.Fatal(err)
		}

		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		fg.SetWatchExpiration(now.Add(7 * 24 * time.Hour))
		k := &gmail.WatchKeeper{
			Client:      func(string) *gmail.Client { return fg.Client() },
			Store:       db,
			RenewBefore: 48 * time.Hour,
			WarnBefore:  24 * time.Hour,
			Now:         func() time.Time { return now },
			Log:         storetest.Quiet,
		}

		acct := gmail.WatchAccount{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L_b", "L_a", "L_a"}}
		k.Sync(ctx, testTopic, []gmail.WatchAccount{acct}, nil)
		k.Sync(ctx, testTopic, []gmail.WatchAccount{acct}, nil) // idempotent while fresh

		calls := fg.WatchCalls()
		if len(calls) != 1 || calls[0].TopicName != testTopic || calls[0].LabelFilterBehavior != "include" ||
			!slices.Equal(calls[0].LabelIds, []string{"L_a", "L_b"}) {
			t.Fatalf("watch calls = %+v", calls)
		}
		w, err := db.GmailWatch(ctx, c.ID)
		if err != nil || w == nil || !w.ExpiresAt.Equal(now.Add(7*24*time.Hour)) || w.State(now, 24*time.Hour) != store.WatchOK {
			t.Fatalf("stored watch = %+v, %v", w, err)
		}

		// Adding another label triggers re-registration with the updated label set.
		acct.LabelIDs = []string{"L_a", "L_b", "L_c"}
		k.Sync(ctx, testTopic, []gmail.WatchAccount{acct}, nil)
		if calls = fg.WatchCalls(); len(calls) != 2 || !slices.Equal(calls[1].LabelIds, []string{"L_a", "L_b", "L_c"}) {
			t.Fatalf("watch calls after label change = %+v", calls)
		}

		// Approaching RenewBefore (48h left) triggers renewal before WarnBefore (24h).
		now = now.Add(5*24*time.Hour + time.Minute)
		fg.SetWatchExpiration(now.Add(7 * 24 * time.Hour))
		k.Sync(ctx, testTopic, []gmail.WatchAccount{acct}, nil)
		if calls = fg.WatchCalls(); len(calls) != 3 {
			t.Fatalf("watch calls after renewal window = %+v", calls)
		}
		if notices, err := db.Notices(ctx); err != nil || len(notices) != 0 {
			t.Fatalf("unexpected notices on healthy renewal = %+v, %v", notices, err)
		}
	})
}

// Stopping watch renewal warns once before expiry, escalates once on expiry, survives
// restarts without duplicates, and resets when renewal recovers.
func TestWatchKeeperWarnsBeforeExpiryAndRecovers(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		fg := fakegmail.New(t)
		ctx := t.Context()

		c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{gmail.ScopeMetadata}, map[string]string{"refresh_token": "r"})
		if err != nil {
			t.Fatal(err)
		}

		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		exp := now.Add(7 * 24 * time.Hour)
		fg.SetWatchExpiration(exp)
		newKeeper := func() *gmail.WatchKeeper {
			return &gmail.WatchKeeper{
				Client:      func(string) *gmail.Client { return fg.Client() },
				Store:       db,
				RenewBefore: 48 * time.Hour,
				WarnBefore:  24 * time.Hour,
				Now:         func() time.Time { return now },
				Log:         storetest.Quiet,
			}
		}
		k := newKeeper()
		acct := []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L1"}}}

		k.Sync(ctx, testTopic, acct, nil)

		// Stop renewal by failing users.watch.
		fg.FailWatch(403)
		// 36h before expiry: inside RenewBefore (48h) so error is recorded, but outside WarnBefore (24h).
		now = exp.Add(-36 * time.Hour)
		k.Sync(ctx, testTopic, acct, nil)
		w, _ := db.GmailWatch(ctx, c.ID)
		if w == nil || !strings.Contains(w.LastError, "403") {
			t.Fatalf("expected renewal error recorded, got %+v", w)
		}
		if notices, _ := db.Notices(ctx); len(notices) != 0 {
			t.Fatalf("warned too early: %+v", notices)
		}

		// 12h before expiry: inside WarnBefore -> one watch_expiring notice.
		now = exp.Add(-12 * time.Hour)
		k.Sync(ctx, testTopic, acct, nil)
		k.Sync(ctx, testTopic, acct, nil)
		// A fresh WatchKeeper (as after a restart) must not duplicate the warning.
		k = newKeeper()
		k.Sync(ctx, testTopic, acct, nil)

		notices, err := db.Notices(ctx)
		if err != nil || len(notices) != 1 || notices[0].Kind != store.NoticeWatchExpiring || notices[0].Subject != "google:me@example.com" {
			t.Fatalf("notices before expiry = %+v, %v", notices, err)
		}

		// Past expiry -> one watch_expired notice.
		now = exp.Add(time.Minute)
		k.Sync(ctx, testTopic, acct, nil)
		k.Sync(ctx, testTopic, acct, nil)
		notices, err = db.Notices(ctx)
		if err != nil || len(notices) != 2 || notices[1].Kind != store.NoticeWatchExpired {
			t.Fatalf("notices after expiry = %+v, %v", notices, err)
		}

		// Recovery clears errors and notification markers.
		fg.FailWatch(0)
		nextExp := now.Add(7 * 24 * time.Hour)
		fg.SetWatchExpiration(nextExp)
		k.Sync(ctx, testTopic, acct, nil)
		w, _ = db.GmailWatch(ctx, c.ID)
		if w == nil || w.LastError != "" || !w.WarnedAt.IsZero() || !w.ExpiredNotifiedAt.IsZero() || !w.ExpiresAt.Equal(nextExp) {
			t.Fatalf("recovered watch = %+v", w)
		}

		// A later incident can warn again.
		k.PauseRenewal = true
		now = nextExp.Add(-6 * time.Hour)
		k.Sync(ctx, testTopic, acct, nil)
		notices, _ = db.Notices(ctx)
		if len(notices) != 3 || notices[2].Kind != store.NoticeWatchExpiring {
			t.Fatalf("second incident notices = %+v", notices)
		}
	})
}

func TestWatchKeeperInitialFailureAndStaleCleanup(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		fg := fakegmail.New(t)
		ctx := t.Context()

		c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{gmail.ScopeMetadata}, map[string]string{"refresh_token": "r"})
		if err != nil {
			t.Fatal(err)
		}
		fg.FailWatch(403)
		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		k := &gmail.WatchKeeper{
			Client:      func(string) *gmail.Client { return fg.Client() },
			Store:       db,
			RenewBefore: 48 * time.Hour,
			WarnBefore:  24 * time.Hour,
			Now:         func() time.Time { return now },
			Log:         storetest.Quiet,
		}
		acct := []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L1"}}}
		k.Sync(ctx, testTopic, acct, nil)
		k.Sync(ctx, testTopic, acct, nil)

		notices, _ := db.Notices(ctx)
		if len(notices) != 1 || notices[0].Kind != store.NoticeWatchFailed {
			t.Fatalf("initial failure notices = %+v", notices)
		}

		// Paused connector keeps its watch row.
		k.Sync(ctx, testTopic, nil, map[int64]bool{c.ID: true})
		if w, _ := db.GmailWatch(ctx, c.ID); w == nil {
			t.Fatal("paused connector watch was deleted")
		}

		// Connector with neither active nor paused subscriptions drops its stale watch row.
		k.Sync(ctx, testTopic, nil, nil)
		if w, _ := db.GmailWatch(ctx, c.ID); w != nil {
			t.Fatalf("stale watch kept: %+v", w)
		}
	})
}
