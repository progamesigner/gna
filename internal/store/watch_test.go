package store_test

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
)

func TestGmailWatchLifecycleAndIdentityIsolation(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()

		cPersonal, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{"https://www.googleapis.com/auth/gmail.metadata"}, map[string]string{"refresh_token": "r1"})
		if err != nil {
			t.Fatal(err)
		}
		cCompany, err := db.PutConnector(ctx, "company", "google", "work@example.com",
			[]string{"https://www.googleapis.com/auth/gmail.metadata"}, map[string]string{"refresh_token": "r2"})
		if err != nil {
			t.Fatal(err)
		}

		if got, err := db.GmailWatch(ctx, cPersonal.ID); err != nil || got != nil {
			t.Fatalf("empty watch = %+v, %v", got, err)
		}

		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		topic := "projects/p/topics/gmail"

		// Initial failure creates a row with NULL expires_at.
		if err := db.RecordGmailWatchError(ctx, cPersonal.ID, topic, []string{"L1"}, "forbidden", now); err != nil {
			t.Fatal(err)
		}
		w, err := db.GmailWatch(ctx, cPersonal.ID)
		if err != nil || w == nil || !w.ExpiresAt.IsZero() || w.LastError != "forbidden" || w.State(now, 24*time.Hour) != store.WatchFailed {
			t.Fatalf("failed watch = %+v, %v", w, err)
		}

		// Successful registration clears the error and sets expiration.
		exp := now.Add(7 * 24 * time.Hour)
		if err := db.SaveGmailWatch(ctx, cPersonal.ID, topic, []string{"L1", "L2"}, "2001", exp, now, true); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, cPersonal.ID)
		if err != nil || w == nil || !w.ExpiresAt.Equal(exp) || w.LastError != "" || w.HistoryID != "2001" ||
			!slices.Equal(w.LabelIDs, []string{"L1", "L2"}) || w.State(now, 24*time.Hour) != store.WatchOK {
			t.Fatalf("saved watch = %+v, %v", w, err)
		}

		// Renewal failure preserves expiration and notification markers.
		wrote, err := db.NotifyGmailWatch(ctx, cPersonal.ID, exp, store.NoticeWatchExpiring, "expiring soon", now.Add(6*24*time.Hour))
		if err != nil || !wrote {
			t.Fatalf("notify expiring = %v, %v", wrote, err)
		}
		if err := db.RecordGmailWatchError(ctx, cPersonal.ID, topic, []string{"L1", "L2"}, "http 503", now.Add(6*24*time.Hour+time.Minute)); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, cPersonal.ID)
		if err != nil || !w.ExpiresAt.Equal(exp) || w.WarnedAt.IsZero() || w.LastError != "http 503" {
			t.Fatalf("watch after error = %+v, %v", w, err)
		}
		if got := w.State(exp.Add(-12*time.Hour), 24*time.Hour); got != store.WatchExpiring {
			t.Fatalf("state before expiry = %s, want expiring", got)
		}
		if got := w.State(exp, 24*time.Hour); got != store.WatchExpired {
			t.Fatalf("state at expiry = %s, want expired", got)
		}

		// Recovery with clearNotices resets warned_at and expired_notified_at without duplicating watch_expired.
		wrote, err = db.NotifyGmailWatch(ctx, cPersonal.ID, exp, store.NoticeWatchExpired, "watch expired", exp)
		if err != nil || !wrote {
			t.Fatalf("notify expired = %v, %v", wrote, err)
		}
		nextExp := exp.Add(7 * 24 * time.Hour)
		if err := db.SaveGmailWatch(ctx, cPersonal.ID, topic, []string{"L1", "L2"}, "3000", nextExp, exp.Add(time.Minute), true); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, cPersonal.ID)
		if err != nil || !w.WarnedAt.IsZero() || !w.ExpiredNotifiedAt.IsZero() || w.LastError != "" {
			t.Fatalf("recovered watch = %+v, %v", w, err)
		}

		// Identity isolation in GmailWatches and watch notices.
		if err := db.SaveGmailWatch(ctx, cCompany.ID, topic, []string{"Work"}, "4000", nextExp, now, true); err != nil {
			t.Fatal(err)
		}
		personalWatches, err := db.GmailWatches(ctx, "personal")
		if err != nil || len(personalWatches) != 1 || personalWatches[0].Account != "me@example.com" {
			t.Fatalf("personal watches = %+v, %v", personalWatches, err)
		}
		allWatches, err := db.GmailWatches(ctx, "")
		if err != nil || len(allWatches) != 2 {
			t.Fatalf("all watches = %+v, %v", allWatches, err)
		}

		if err := db.Notice(ctx, store.Notice{Kind: store.NoticeWatchFailed, ConnectorID: cPersonal.ID, Detail: "watch_failed detail"}); err != nil {
			t.Fatalf("notice watch_failed: %v", err)
		}
		if err := db.Notice(ctx, store.Notice{Kind: store.NoticeWatchExpiring, ConnectorID: cCompany.ID, Detail: "company warning"}); err != nil {
			t.Fatal(err)
		}
		pNotices, err := db.RecentNotices(ctx, "personal", 10)
		if err != nil || len(pNotices) != 3 {
			t.Fatalf("personal notices = %+v, %v", pNotices, err)
		}
		cNotices, err := db.RecentNotices(ctx, "company", 10)
		if err != nil || len(cNotices) != 1 || cNotices[0].Subject != "google:work@example.com" {
			t.Fatalf("company notices = %+v, %v", cNotices, err)
		}

		if err := db.DeleteGmailWatch(ctx, cCompany.ID); err != nil {
			t.Fatal(err)
		}
		if got, err := db.GmailWatch(ctx, cCompany.ID); err != nil || got != nil {
			t.Fatalf("deleted watch = %+v, %v", got, err)
		}
	})
}

func TestRecordFallbackCountsNewItemsAtomically(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		sub := storetest.Subscription(t, db, "personal", "billing", "me@example.com", "Label_billing", "gmail-billing")
		t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
		if err := db.PutCursor(ctx, sub, "1000", t0); err != nil {
			t.Fatal(err)
		}

		// Stale worker rollback must not leave a catch-up row.
		stale := sub
		stale.Version++
		if _, err := db.RecordFallback(ctx, stale, []store.Change{{Item: "m1", Object: "t1"}}, "1001", t0.Add(time.Minute), store.StatusShadow); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("stale err = %v", err)
		}
		if got, err := db.Catchups(ctx, sub.ID, t0, t0.Add(time.Hour)); err != nil || len(got) != 0 {
			t.Fatalf("catchups after rollback = %+v, %v", got, err)
		}

		// Two items in one thread + one item in another = 3 newly recorded items.
		changes := []store.Change{
			{Item: "m1", Object: "t1"},
			{Item: "m2", Object: "t1"},
			{Item: "m3", Object: "t2"},
		}
		if events, err := db.RecordFallback(ctx, sub, changes, "1003", t0.Add(5*time.Minute), store.StatusShadow); err != nil || len(events) != 2 {
			t.Fatalf("record fallback = %+v, %v", events, err)
		}

		// Replaying the same changes records 0 new items and inserts no new catch-up row.
		if events, err := db.RecordFallback(ctx, sub, changes, "1003", t0.Add(10*time.Minute), store.StatusShadow); err != nil || len(events) != 0 {
			t.Fatalf("replay fallback = %+v, %v", events, err)
		}

		// Normal push-triggered Record does not insert a fallback catch-up row.
		if events, err := db.Record(ctx, sub, []store.Change{{Item: "m4", Object: "t3"}}, "1004", t0.Add(12*time.Minute), store.StatusShadow); err != nil || len(events) != 1 {
			t.Fatalf("push record = %+v, %v", events, err)
		}

		h, err := db.Health(ctx, "personal", t0)
		if err != nil || len(h) != 1 || len(h[0].Catchups) != 1 || h[0].Catchups[0].Items != 3 {
			t.Fatalf("health = %+v, %v", h, err)
		}
	})
}

func TestHasCredential(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		if ok, err := db.HasCredential(ctx, "gmail.pubsub"); err != nil || ok {
			t.Fatalf("before set = %v, %v", ok, err)
		}
		if err := db.SetCredential(ctx, "gmail.pubsub", map[string]string{"topic": "t"}); err != nil {
			t.Fatal(err)
		}
		if ok, err := db.HasCredential(ctx, "gmail.pubsub"); err != nil || !ok {
			t.Fatalf("after set = %v, %v", ok, err)
		}
		if err := db.DeleteCredential(ctx, "gmail.pubsub"); err != nil {
			t.Fatal(err)
		}
		if ok, err := db.HasCredential(ctx, "gmail.pubsub"); err != nil || ok {
			t.Fatalf("after delete = %v, %v", ok, err)
		}
	})
}

func execWatchSQL(t *testing.T, dsn string, stmts ...string) {
	t.Helper()
	drv, openDSN := "sqlite", "file:"+dsn+"?_pragma=busy_timeout(5000)"
	if strings.HasPrefix(dsn, "postgres") {
		drv, openDSN = "pgx", dsn
	}
	raw, err := sql.Open(drv, openDSN)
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

func blockNoticeInserts(t *testing.T, dsn string) func() {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres") {
		execWatchSQL(t, dsn,
			`CREATE OR REPLACE FUNCTION test_store_fail_notice_fn() RETURNS trigger AS $$
			BEGIN
				RAISE EXCEPTION 'injected notice failure';
			END;
			$$ LANGUAGE plpgsql`,
			`CREATE TRIGGER test_store_fail_notice BEFORE INSERT ON notice FOR EACH ROW EXECUTE FUNCTION test_store_fail_notice_fn()`,
		)
		return func() {
			execWatchSQL(t, dsn,
				`DROP TRIGGER IF EXISTS test_store_fail_notice ON notice`,
				`DROP FUNCTION IF EXISTS test_store_fail_notice_fn()`,
			)
		}
	}
	execWatchSQL(t, dsn, `CREATE TRIGGER test_store_fail_notice BEFORE INSERT ON notice
		BEGIN SELECT RAISE(ABORT, 'injected notice failure'); END`)
	return func() { execWatchSQL(t, dsn, `DROP TRIGGER IF EXISTS test_store_fail_notice`) }
}

func TestNotifyGmailWatchGuardsAndAtomicity(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()

		c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{"https://www.googleapis.com/auth/gmail.metadata"}, map[string]string{"refresh_token": "r1"})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		topic := "projects/p/topics/gmail"

		// Initial failure allows watch_failed once; rollback on notice insert preserves NULL marker.
		if err := db.RecordGmailWatchError(ctx, c.ID, topic, []string{"L1"}, "forbidden", now); err != nil {
			t.Fatal(err)
		}
		restore := blockNoticeInserts(t, dsn)
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, time.Time{}, store.NoticeWatchFailed, "failed", now); err == nil || wrote {
			t.Fatalf("expected rollback error, got wrote=%v err=%v", wrote, err)
		}
		restore()
		if w, err := db.GmailWatch(ctx, c.ID); err != nil || !w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("marker persisted after rollback: %+v, %v", w, err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, time.Time{}, store.NoticeWatchFailed, "failed", now); err != nil || !wrote {
			t.Fatalf("first watch_failed = %v, %v", wrote, err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, time.Time{}, store.NoticeWatchFailed, "failed again", now); err != nil || wrote {
			t.Fatalf("duplicate watch_failed = %v, %v", wrote, err)
		}

		// Stale expectedExpiresAt writes no notice once the watch has moved on.
		exp := now.Add(7 * 24 * time.Hour)
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "100", exp, now, true); err != nil {
			t.Fatal(err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, exp.Add(-time.Hour), store.NoticeWatchExpiring, "stale", exp.Add(-12*time.Hour)); err != nil || wrote {
			t.Fatalf("stale expiring = %v, %v", wrote, err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, exp, store.NoticeWatchExpiring, "expiring", exp.Add(-12*time.Hour)); err != nil || !wrote {
			t.Fatalf("current expiring = %v, %v", wrote, err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, exp, store.NoticeWatchExpiring, "expiring again", exp.Add(-11*time.Hour)); err != nil || wrote {
			t.Fatalf("duplicate expiring = %v, %v", wrote, err)
		}

		// Invalid kind or mismatched expected expiration returns an error.
		if _, err := db.NotifyGmailWatch(ctx, c.ID, time.Time{}, store.NoticeWatchExpired, "bad", exp); err == nil {
			t.Fatal("expected error for zero expiration with watch_expired")
		}
		if _, err := db.NotifyGmailWatch(ctx, c.ID, exp, store.NoticeWatchFailed, "bad", exp); err == nil {
			t.Fatal("expected error for non-zero expiration with watch_failed")
		}
		if _, err := db.NotifyGmailWatch(ctx, c.ID, exp, store.NoticeConnectorRevoked, "bad", exp); err == nil {
			t.Fatal("expected error for unsupported notice kind")
		}

		ns, err := db.Notices(ctx)
		if err != nil || len(ns) != 2 || ns[0].Kind != store.NoticeWatchFailed || ns[1].Kind != store.NoticeWatchExpiring {
			t.Fatalf("notices = %+v, %v", ns, err)
		}
	})
}

func TestSaveGmailWatchRecordsUnnotifiedExpiryAtomically(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()

		c, err := db.PutConnector(ctx, "personal", "google", "me@example.com",
			[]string{"https://www.googleapis.com/auth/gmail.metadata"}, map[string]string{"refresh_token": "r1"})
		if err != nil {
			t.Fatal(err)
		}
		t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		exp1 := t0.Add(7 * 24 * time.Hour)
		topic := "projects/p/topics/gmail"
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "100", exp1, t0, true); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordGmailWatchError(ctx, c.ID, topic, []string{"L1"}, "http 503", exp1.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}

		// If notice insertion fails during late renewal, the old expired row stays intact.
		restore := blockNoticeInserts(t, dsn)
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "200", exp1.Add(169*time.Hour), exp1.Add(time.Hour), true); err == nil {
			t.Fatal("expected SaveGmailWatch rollback error")
		}
		restore()
		w, err := db.GmailWatch(ctx, c.ID)
		if err != nil || !w.ExpiresAt.Equal(exp1) || !w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("watch mutated on rollback: %+v, %v", w, err)
		}

		// Retrying late renewal with clearNotices=true atomically records watch_expired and resets markers.
		exp2 := exp1.Add(169 * time.Hour)
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "200", exp2, exp1.Add(time.Hour), true); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, c.ID)
		if err != nil || !w.ExpiresAt.Equal(exp2) || w.LastError != "" || !w.WarnedAt.IsZero() || !w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("watch after late renewal = %+v, %v", w, err)
		}

		// Late renewal returning a short (still expiring) watch with clearNotices=false records the prior
		// expiry and leaves expired_notified_at NULL for the new short watch.
		shortExp := exp2.Add(6 * time.Hour)
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "300", shortExp, exp2.Add(time.Hour), false); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, c.ID)
		if err != nil || !w.ExpiresAt.Equal(shortExp) || !w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("watch after short late renewal = %+v, %v", w, err)
		}

		// Degenerate late renewal returning an already-expired timestamp sets expired_notified_at so
		// a follow-up NotifyGmailWatch does not duplicate watch_expired.
		staleNow := shortExp.Add(time.Hour)
		if err := db.SaveGmailWatch(ctx, c.ID, topic, []string{"L1"}, "400", shortExp, staleNow, false); err != nil {
			t.Fatal(err)
		}
		w, err = db.GmailWatch(ctx, c.ID)
		if err != nil || w.ExpiredNotifiedAt.IsZero() {
			t.Fatalf("watch after already-expired renewal = %+v, %v", w, err)
		}
		if wrote, err := db.NotifyGmailWatch(ctx, c.ID, shortExp, store.NoticeWatchExpired, "dup", staleNow); err != nil || wrote {
			t.Fatalf("duplicate watch_expired after already-expired renewal = %v, %v", wrote, err)
		}

		ns, err := db.Notices(ctx)
		if err != nil || len(ns) != 3 {
			t.Fatalf("notices = %+v, %v (want 3 watch_expired notices)", ns, err)
		}
		for i, n := range ns {
			if n.Kind != store.NoticeWatchExpired {
				t.Fatalf("notice[%d] = %+v, want watch_expired", i, n)
			}
		}
		if !strings.Contains(ns[0].Detail, "http 503") {
			t.Fatalf("first watch_expired lost prior error: %q", ns[0].Detail)
		}
	})
}
