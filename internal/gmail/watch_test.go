package gmail_test

import (
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"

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
		for _, want := range []string{"same project as the Google OAuth client", "publish", "HTTP 403"} {
			if !strings.Contains(notices[0].Detail, want) {
				t.Errorf("watch_failed detail %q does not mention %q", notices[0].Detail, want)
			}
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

func execRaw(t *testing.T, dsn string, stmts ...string) {
	t.Helper()
	driver, openDSN := "sqlite", "file:"+dsn+"?_pragma=busy_timeout(5000)"
	if strings.HasPrefix(dsn, "postgres") {
		driver, openDSN = "pgx", dsn
	}
	raw, err := sql.Open(driver, openDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, stmt := range stmts {
		if _, err := raw.Exec(stmt); err != nil {
			t.Fatalf("%v in %s", err, stmt)
		}
	}
}

func failWatchMarkerWrite(t *testing.T, dsn string) func() {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres") {
		execRaw(t, dsn,
			`CREATE OR REPLACE FUNCTION test_fail_watch_marker_fn() RETURNS trigger AS $$
			BEGIN
				IF (OLD.warned_at IS NULL AND NEW.warned_at IS NOT NULL) OR
				   (OLD.expired_notified_at IS NULL AND NEW.expired_notified_at IS NOT NULL) THEN
					RAISE EXCEPTION 'injected marker write interruption';
				END IF;
				RETURN NEW;
			END;
			$$ LANGUAGE plpgsql`,
			`CREATE TRIGGER test_fail_watch_marker BEFORE UPDATE ON gmail_watch FOR EACH ROW EXECUTE FUNCTION test_fail_watch_marker_fn()`,
		)
		return func() {
			execRaw(t, dsn,
				`DROP TRIGGER IF EXISTS test_fail_watch_marker ON gmail_watch`,
				`DROP FUNCTION IF EXISTS test_fail_watch_marker_fn()`,
			)
		}
	}
	execRaw(t, dsn, `CREATE TRIGGER test_fail_watch_marker BEFORE UPDATE ON gmail_watch
		WHEN (OLD.warned_at IS NULL AND NEW.warned_at IS NOT NULL) OR
		     (OLD.expired_notified_at IS NULL AND NEW.expired_notified_at IS NOT NULL)
		BEGIN SELECT RAISE(ABORT, 'injected marker write interruption'); END`)
	return func() { execRaw(t, dsn, `DROP TRIGGER IF EXISTS test_fail_watch_marker`) }
}

func failNoticeInsert(t *testing.T, dsn string) func() {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres") {
		execRaw(t, dsn,
			`CREATE OR REPLACE FUNCTION test_fail_watch_notice_fn() RETURNS trigger AS $$
			BEGIN
				RAISE EXCEPTION 'injected notice insert interruption';
			END;
			$$ LANGUAGE plpgsql`,
			`CREATE TRIGGER test_fail_watch_notice BEFORE INSERT ON notice FOR EACH ROW EXECUTE FUNCTION test_fail_watch_notice_fn()`,
		)
		return func() {
			execRaw(t, dsn,
				`DROP TRIGGER IF EXISTS test_fail_watch_notice ON notice`,
				`DROP FUNCTION IF EXISTS test_fail_watch_notice_fn()`,
			)
		}
	}
	execRaw(t, dsn, `CREATE TRIGGER test_fail_watch_notice BEFORE INSERT ON notice
		BEGIN SELECT RAISE(ABORT, 'injected notice insert interruption'); END`)
	return func() { execRaw(t, dsn, `DROP TRIGGER IF EXISTS test_fail_watch_notice`) }
}

// Interruption between a watch notice and its marker must neither duplicate the notice
// on restart nor leave a marker set without a notice.
func TestWatchKeeperNoDuplicateNoticesOnMarkerInterruption(t *testing.T) {
	cases := []struct {
		name string
		kind string
	}{
		{name: "watch_failed", kind: store.NoticeWatchFailed},
		{name: "watch_expiring", kind: store.NoticeWatchExpiring},
		{name: "watch_expired", kind: store.NoticeWatchExpired},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
				acct := []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L1"}}}

				wantPrior := 0
				switch tc.kind {
				case store.NoticeWatchFailed:
					fg.FailWatch(403)
				case store.NoticeWatchExpiring:
					newKeeper().Sync(ctx, testTopic, acct, nil)
					fg.FailWatch(403)
					now = exp.Add(-24 * time.Hour)
				case store.NoticeWatchExpired:
					newKeeper().Sync(ctx, testTopic, acct, nil)
					fg.FailWatch(403)
					now = exp.Add(-24 * time.Hour)
					newKeeper().Sync(ctx, testTopic, acct, nil)
					wantPrior = 1
					now = exp
				}

				// Simulate failure on the marker write: notice must roll back with it.
				restoreMarker := failWatchMarkerWrite(t, dsn)
				newKeeper().Sync(ctx, testTopic, acct, nil)
				restoreMarker()

				if ns, err := db.Notices(ctx); err != nil || len(ns) != wantPrior {
					t.Fatalf("after marker interruption notices = %+v, %v (want %d)", ns, err, wantPrior)
				}

				// Simulate failure on the notice insert: marker must roll back with it.
				restoreNotice := failNoticeInsert(t, dsn)
				newKeeper().Sync(ctx, testTopic, acct, nil)
				restoreNotice()

				// Restart after both interruptions clear: exactly one notice of tc.kind is written.
				newKeeper().Sync(ctx, testTopic, acct, nil)
				newKeeper().Sync(ctx, testTopic, acct, nil)

				ns, err := db.Notices(ctx)
				if err != nil {
					t.Fatal(err)
				}
				count := 0
				for _, n := range ns {
					if n.Kind == tc.kind {
						count++
					}
				}
				if count != 1 {
					t.Fatalf("%s notice count = %d, want 1 (all notices = %+v)", tc.kind, count, ns)
				}
			})
		})
	}
}

// A successful renewal after the stored watch expiration still records one watch_expired
// notice before resetting the alert state for the new watch.
func TestWatchKeeperRecordsExpiryOnSuccessfulLateRenewal(t *testing.T) {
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
		acct := []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L1"}}}

		// Register initial watch.
		newKeeper().Sync(ctx, testTopic, acct, nil)

		// Fail at E-24h -> watch_expiring recorded.
		fg.FailWatch(403)
		now = exp.Add(-24 * time.Hour)
		newKeeper().Sync(ctx, testTopic, acct, nil)

		// Stop/restart at E+1h where renewal succeeds immediately with E+169h.
		fg.FailWatch(0)
		now = exp.Add(time.Hour)
		nextExp := exp.Add(169 * time.Hour)
		fg.SetWatchExpiration(nextExp)
		newKeeper().Sync(ctx, testTopic, acct, nil)
		newKeeper().Sync(ctx, testTopic, acct, nil)

		ns, err := db.Notices(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(ns) != 2 || ns[0].Kind != store.NoticeWatchExpiring || ns[1].Kind != store.NoticeWatchExpired {
			t.Fatalf("notices after late renewal = %+v, want [watch_expiring, watch_expired]", ns)
		}
		if !strings.Contains(ns[1].Detail, exp.UTC().Format(time.RFC3339)) || !strings.Contains(ns[1].Detail, "403") {
			t.Fatalf("watch_expired detail = %q", ns[1].Detail)
		}
		w, err := db.GmailWatch(ctx, c.ID)
		if err != nil || w == nil || !w.ExpiresAt.Equal(nextExp) || w.LastError != "" || !w.WarnedAt.IsZero() || !w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("watch after late renewal = %+v, %v", w, err)
		}

		// Ordinary reload crossing nextExp without prior warning also records watch_expired.
		now = nextExp.Add(time.Hour)
		thirdExp := nextExp.Add(169 * time.Hour)
		fg.SetWatchExpiration(thirdExp)
		newKeeper().Sync(ctx, testTopic, acct, nil)

		ns, err = db.Notices(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(ns) != 3 || ns[2].Kind != store.NoticeWatchExpired {
			t.Fatalf("notices after unwarned late renewal = %+v", ns)
		}

		// Control: successful renewal inside WarnBefore but strictly before expiry writes no notice.
		now = thirdExp.Add(-12 * time.Hour)
		fourthExp := now.Add(7 * 24 * time.Hour)
		fg.SetWatchExpiration(fourthExp)
		newKeeper().Sync(ctx, testTopic, acct, nil)
		ns, err = db.Notices(ctx)
		if err != nil || len(ns) != 3 {
			t.Fatalf("unexpected notice on pre-expiry renewal = %+v, %v", ns, err)
		}
	})
}

// A paused connector still loses its watch, and that leaves a notice without asking Google.
func TestPausedWatchExpiryIsReportedWithoutRenewal(t *testing.T) {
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
		k := &gmail.WatchKeeper{
			Client: func(string) *gmail.Client { return fg.Client() },
			Store:  db, RenewBefore: 48 * time.Hour, WarnBefore: 24 * time.Hour,
			Now: func() time.Time { return now }, Log: storetest.Quiet,
		}
		k.Sync(ctx, testTopic, []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal",
			Account: "me@example.com", LabelIDs: []string{"L1"}}}, nil)

		paused := map[int64]bool{c.ID: true}
		for i, step := range []struct {
			at   time.Time
			kind string
		}{
			{exp.Add(-12 * time.Hour), store.NoticeWatchExpiring},
			{exp.Add(time.Minute), store.NoticeWatchExpired},
		} {
			now = step.at
			k.Sync(ctx, testTopic, nil, paused)
			k.Sync(ctx, testTopic, nil, paused)
			notices, err := db.Notices(ctx)
			if err != nil || len(notices) != i+1 || notices[i].Kind != step.kind {
				t.Fatalf("notices at %s = %+v, %v", step.at, notices, err)
			}
		}
		if n := fg.WatchAttempts(); n != 1 {
			t.Fatalf("%d watch calls, want only the registration", n)
		}
	})
}

// A registration can take minutes to fail, and the wait starts when it has.
func TestWatchRetryWaitStartsAtTheFailure(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		fg := fakegmail.New(t)
		fg.FailWatch(403)
		c, err := db.PutConnector(t.Context(), "personal", "google", "me@example.com",
			[]string{gmail.ScopeMetadata}, map[string]string{"refresh_token": "r"})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		k := &gmail.WatchKeeper{
			Client: func(string) *gmail.Client {
				now = now.Add(4 * time.Minute) // Gmail takes this long to answer
				return fg.Client()
			},
			Store: db, RenewBefore: 48 * time.Hour, WarnBefore: 24 * time.Hour,
			Backoff: func(int) time.Duration { return time.Minute },
			Now:     func() time.Time { return now },
			Log:     storetest.Quiet,
		}
		acct := []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal", Account: "me@example.com", LabelIDs: []string{"L1"}}}
		k.Sync(t.Context(), testTopic, acct, nil)
		k.Sync(t.Context(), testTopic, acct, nil)
		if n := fg.WatchAttempts(); n != 1 {
			t.Fatalf("%d attempts without a wait", n)
		}
		now = now.Add(time.Minute)
		k.Sync(t.Context(), testTopic, acct, nil)
		if n := fg.WatchAttempts(); n != 2 {
			t.Fatalf("%d attempts after the wait", n)
		}
	})
}

// A watch for other settings than the current ones does not deliver what they ask for.
func TestFailedChangeOfAWatchIsReportedOnce(t *testing.T) {
	for name, change := range map[string]struct{ topic, label string }{
		"topic":  {"projects/p/topics/other", "L1"},
		"labels": {testTopic, "L2"},
	} {
		t.Run(name, func(t *testing.T) {
			storetest.Each(t, func(t *testing.T, dsn string) {
				db := storetest.Open(t, dsn)
				fg := fakegmail.New(t)
				ctx := t.Context()
				c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
					[]string{gmail.ScopeMetadata}, map[string]string{"refresh_token": "r"})
				if err != nil {
					t.Fatal(err)
				}
				now := time.Now().UTC().Truncate(time.Second)
				k := &gmail.WatchKeeper{
					Client: func(string) *gmail.Client { return fg.Client() },
					Store:  db, RenewBefore: 48 * time.Hour, WarnBefore: 24 * time.Hour,
					Now: func() time.Time { return now }, Log: storetest.Quiet,
				}
				sync := func(topic, label string) (string, int) {
					t.Helper()
					k.Sync(ctx, topic, []gmail.WatchAccount{{ConnectorID: c.ID, Identity: "personal",
						Account: "me@example.com", LabelIDs: []string{label}}}, nil)
					w, err := db.GmailWatch(ctx, c.ID)
					if err != nil || w == nil {
						t.Fatal(w, err)
					}
					notices, _ := db.Notices(ctx)
					for _, n := range notices {
						if n.Kind != store.NoticeWatchFailed {
							t.Fatalf("notice %+v", n)
						}
					}
					return w.State(now, k.WarnBefore), len(notices)
				}
				if state, n := sync(testTopic, "L1"); state != store.WatchOK || n != 0 {
					t.Fatalf("registered: %s, %d notices", state, n)
				}
				fg.FailWatch(403)
				for range 3 {
					if state, n := sync(change.topic, change.label); state != store.WatchFailed || n != 1 {
						t.Fatalf("change refused: %s, %d notices", state, n)
					}
				}
				fg.FailWatch(0)
				if state, n := sync(change.topic, change.label); state != store.WatchOK || n != 1 {
					t.Fatalf("change accepted: %s, %d notices", state, n)
				}
				// A renewal that fails while the watch still runs is no such failure.
				fg.FailWatch(503)
				now = now.Add(6 * 24 * time.Hour).Add(-12 * time.Hour)
				if state, n := sync(change.topic, change.label); state != store.WatchOK || n != 1 {
					t.Fatalf("renewal refused: %s, %d notices", state, n)
				}
			})
		})
	}
}
