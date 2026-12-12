package detector_test

import (
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/detector"
	"github.com/progamesigner/gna/internal/fakegmail"
	"github.com/progamesigner/gna/internal/gmail"
	"github.com/progamesigner/gna/internal/source"
	"github.com/progamesigner/gna/internal/storetest"
	"github.com/progamesigner/gna/internal/subscription"
)

// Two accounts whose mailboxes happen to use the same thread id never mix: each
// subscription reads only its own account and reports under its own key.
func TestAccountsDoNotMix(t *testing.T) {
	storetest.Each(t, func(t *testing.T, dsn string) {
		ctx := t.Context()
		db := storetest.Open(t, dsn)
		boxes := map[string]*fakegmail.Server{"a@example.com": fakegmail.New(t), "b@example.com": fakegmail.New(t)}
		gm := &gmail.Source{Client: func(account string) *gmail.Client { return boxes[account].Client() }, Store: db}
		d := &detector.Detector{Sources: map[string]source.Source{"gmail": gm}, Store: db, Log: quiet}
		subs := []subscription.Subscription{
			{Identity: "personal", ID: "billing", Source: "gmail", Account: "a@example.com", Filter: label, Trigger: "billing"},
			{Identity: "company", ID: "billing", Source: "gmail", Account: "b@example.com", Filter: label, Trigger: "billing"},
		}
		for _, s := range subs {
			if _, err := d.Tick(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		boxes["a@example.com"].Add("t-same", []string{label}, time.Time{})
		boxes["a@example.com"].Add("t-same", []string{label}, time.Time{})
		boxes["b@example.com"].Add("t-same", []string{label}, time.Time{})

		for i, want := range []int{1, 1} {
			if out, err := d.Tick(ctx, subs[i]); err != nil || out != (detector.Outcome{Events: want}) {
				t.Fatalf("%s: %+v, %v", subs[i].ID, out, err)
			}
		}
		a, _ := db.Events(ctx, "personal", "billing")
		b, _ := db.Events(ctx, "company", "billing")
		if len(a) != 1 || len(a[0].ItemIDs) != 2 || a[0].Identity != "personal" || a[0].Account != "a@example.com" ||
			len(b) != 1 || len(b[0].ItemIDs) != 1 || b[0].Identity != "company" || b[0].Account != "b@example.com" ||
			a[0].IdempotencyKey == b[0].IdempotencyKey {
			t.Fatalf("a = %+v\nb = %+v", a, b)
		}
	})
}
