package store_test

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/secret"
	"github.com/progamesigner/gna/internal/store"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

var sub = subscription.Subscription{Identity: "personal", ID: "billing", Source: "gmail", Account: "me@example.com", Filter: "L", Trigger: "t"}

type grant struct {
	RefreshToken string `json:"refresh_token"`
}

// raw reads every stored value of one column, bypassing decryption.
func raw(t *testing.T, dsn, query string) string {
	t.Helper()
	driver := "sqlite"
	if strings.HasPrefix(dsn, "postgres") {
		driver = "pgx"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var all []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		all = append(all, v)
	}
	return strings.Join(all, "\n")
}

func TestCredentialsAreEncryptedAndSurviveReopen(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		if err := db.SetCredential(ctx, "google.client", map[string]string{"client_secret": "s3cret"}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.PutConnector(ctx, "personal", "google", "Me@Example.com", []string{"scope-a"}, grant{"r3fresh"}); err != nil {
			t.Fatal(err)
		}
		stored := raw(t, dsn, "SELECT sealed FROM credentials") + raw(t, dsn, "SELECT sealed FROM connectors")
		for _, plain := range []string{"s3cret", "r3fresh"} {
			if strings.Contains(stored, plain) {
				t.Fatalf("%q stored in plain text", plain)
			}
		}
		_ = db.Close()

		db = storetest.Open(t, dsn)
		var g grant
		if err := db.ConnectorToken(ctx, "google:me@example.com", &g); err != nil || g.RefreshToken != "r3fresh" {
			t.Fatalf("token = %+v, %v", g, err)
		}
		c, err := db.Connector(ctx, "google:me@example.com")
		if err != nil || c.Account != "me@example.com" || !slices.Equal(c.Scopes, []string{"scope-a"}) || c.Status != store.ConnectorActive {
			t.Fatalf("connector = %+v, %v", c, err)
		}
	})
}

func TestWrongKeyCannotDecrypt(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		if err := db.SetCredential(ctx, "google.client", map[string]string{"a": "b"}); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		other, _ := secret.Open(secret.NewKey())
		db, err := store.Open(ctx, dsn, other, storetest.Quiet)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var out map[string]string
		if err := db.Credential(ctx, "google.client", &out); err == nil {
			t.Fatalf("decrypted with the wrong key: %v", out)
		}
	})
}

func TestConnectorLifecycle(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		for _, a := range []string{"b@example.com", "a@example.com"} {
			if _, err := db.PutConnector(ctx, "personal", "google", a, []string{"s"}, grant{a}); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.MarkConnector(ctx, "google:a@example.com", store.ConnectorRevoked); err != nil {
			t.Fatal(err)
		}
		cs, _ := db.Connectors(ctx)
		if len(cs) != 2 || cs[0].ID != "google:a@example.com" || cs[0].Status != store.ConnectorRevoked || cs[1].Status != store.ConnectorActive {
			t.Fatalf("connectors = %+v", cs)
		}
		// Re-authorizing replaces the token and makes the connector active again.
		if _, err := db.PutConnector(ctx, "personal", "google", "a@example.com", []string{"s"}, grant{"new"}); err != nil {
			t.Fatal(err)
		}
		var g grant
		if c, _ := db.Connector(ctx, "google:a@example.com"); c.Status != store.ConnectorActive {
			t.Fatalf("status = %s", c.Status)
		}
		if _ = db.ConnectorToken(ctx, "google:a@example.com", &g); g.RefreshToken != "new" {
			t.Fatalf("token = %+v", g)
		}
		if err := db.DeleteConnector(ctx, "google:a@example.com"); err != nil {
			t.Fatal(err)
		}
		for _, err := range []error{
			db.DeleteConnector(ctx, "google:a@example.com"),
			db.ConnectorToken(ctx, "google:a@example.com", &g),
			db.MarkConnector(ctx, "google:nobody", store.ConnectorActive),
			db.DeleteCredential(ctx, "nothing"),
			db.Credential(ctx, "nothing", &g),
		} {
			if !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("err = %v", err)
			}
		}
	})
}

func TestRecordGroupsByObjectAndNeverRepeats(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		changes := []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t2"}, {Item: "m3", Object: "t1"}, {Item: "m1", Object: "t1"}}
		events, err := db.Record(ctx, sub, changes, "100", time.Now(), store.StatusShadow)
		if err != nil || len(events) != 2 || !slices.Equal(events[0].ItemIDs, []string{"m1", "m3"}) ||
			events[0].IdempotencyKey != "gna:personal:gmail:billing:t1:m3" {
			t.Fatalf("events = %+v, %v", events, err)
		}
		again, err := db.Record(ctx, sub, changes, "101", time.Now(), store.StatusShadow)
		if err != nil || len(again) != 0 {
			t.Fatalf("replay = %+v, %v", again, err)
		}
		if c, _ := db.Cursor(ctx, sub.Identity, sub.ID); c == nil || c.Version != "101" || !c.Matches(sub) {
			t.Fatalf("cursor = %+v", c)
		}
		moved := sub
		moved.Filter = "other"
		if c, _ := db.Cursor(ctx, sub.Identity, sub.ID); c.Matches(moved) {
			t.Fatal("a cursor must not match a subscription with another filter")
		}
	})
}

func TestEventDeliveryStatus(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		events, _ := db.Record(ctx, sub, []store.Change{{Item: "m1", Object: "t1"}, {Item: "m2", Object: "t2"}}, "1", time.Now(), store.StatusPending)
		if err := db.MarkFailed(ctx, events[0].ID, errors.New("503")); err != nil {
			t.Fatal(err)
		}
		if err := db.MarkDelivered(ctx, events[1].ID); err != nil {
			t.Fatal(err)
		}
		pending, _ := db.PendingEvents(ctx, sub.Identity, sub.ID)
		if len(pending) != 1 || pending[0].ID != events[0].ID || pending[0].Attempts != 1 || pending[0].LastError != "503" {
			t.Fatalf("pending = %+v", pending)
		}
	})
}

func TestConnectorCannotChangeIdentity(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		if _, err := db.PutConnector(ctx, "personal", "google", "Me@Example.com", []string{"original"}, grant{"original"}); err != nil {
			t.Fatal(err)
		}
		if _, err := db.PutConnector(ctx, "company", "google", "me@example.com", []string{"replacement"}, grant{"replacement"}); err == nil ||
			!strings.Contains(err.Error(), "personal") || !strings.Contains(err.Error(), "company") {
			t.Fatalf("identity change = %v", err)
		}
		c, err := db.Connector(ctx, "google:me@example.com")
		if err != nil || c.Identity != "personal" || !slices.Equal(c.Scopes, []string{"original"}) {
			t.Fatalf("connector = %+v, %v", c, err)
		}
		var token grant
		if err := db.ConnectorToken(ctx, c.ID, &token); err != nil || token.RefreshToken != "original" {
			t.Fatalf("token = %+v, %v", token, err)
		}
	})
}

func TestIdentitiesHaveSeparateLedgers(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		db := storetest.Open(t, dsn)
		ctx := t.Context()
		for _, identity := range []string{"personal", "company"} {
			s := sub
			s.Identity = identity
			events, err := db.Record(ctx, s, []store.Change{{Item: "m1", Object: "t1"}}, identity, time.Now(), store.StatusPending)
			if err != nil || len(events) != 1 || events[0].Identity != identity || events[0].IdempotencyKey != "gna:"+identity+":gmail:billing:t1:m1" {
				t.Fatalf("events = %+v, %v", events, err)
			}
			other := s
			other.Identity = "unrelated"
			c, err := db.Cursor(ctx, identity, s.ID)
			if err != nil || !c.Matches(s) || c.Matches(other) {
				t.Fatalf("cursor = %+v, %v", c, err)
			}
			if done, err := db.Reported(ctx, "unrelated", s.ID, "m1"); err != nil || done {
				t.Fatalf("other identity reported = %v, %v", done, err)
			}
			if again, err := db.Record(ctx, s, []store.Change{{Item: "m1", Object: "t1"}}, identity, time.Now(), store.StatusPending); err != nil || len(again) != 0 {
				t.Fatalf("replay = %+v, %v", again, err)
			}
		}
		for _, identity := range []string{"personal", "company"} {
			if c, err := db.Cursor(ctx, identity, sub.ID); err != nil || c == nil || c.Version != identity {
				t.Fatalf("cursor = %+v, %v", c, err)
			}
		}
		if err := db.DeleteCursor(ctx, "personal", sub.ID); err != nil {
			t.Fatal(err)
		}
		if c, err := db.Cursor(ctx, "company", sub.ID); err != nil || c == nil {
			t.Fatalf("company cursor = %+v, %v", c, err)
		}
		for _, identity := range []string{"personal", "company"} {
			got, err := db.PendingEvents(ctx, identity, sub.ID)
			if err != nil || len(got) != 1 || got[0].Identity != identity {
				t.Fatalf("pending = %+v, %v", got, err)
			}
		}
	})
}
