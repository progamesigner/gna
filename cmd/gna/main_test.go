package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/progamesigner/gna/internal/connector"
	"github.com/progamesigner/gna/internal/storetest"
)

func TestConnectorAddRequiresIdentity(t *testing.T) {
	a := &app{}
	for _, identity := range []string{"", "Company", "company:other", strings.Repeat("a", 65)} {
		err := a.connectorAdd(t.Context(), []string{"google", "--identity", identity, "--account", "me@example.com"}, nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "--identity") {
			t.Fatalf("identity %q: %v", identity, err)
		}
	}
	for _, identity := range []string{"personal", "company_1", "company-1", strings.Repeat("a", 64)} {
		err := a.connectorAdd(t.Context(), []string{"google", "--identity", identity}, nil, io.Discard)
		if err == nil || err.Error() != "--account is required" {
			t.Fatalf("identity %q: %v", identity, err)
		}
	}
}

func TestServeTakesNoArguments(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"serve", "--help"}, nil, &out); err != nil || out.String() != usage {
		t.Fatalf("help = %q, %v", out.String(), err)
	}
	if err := run(t.Context(), []string{"serve", "typo"}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "typo") {
		t.Fatalf("err = %v", err)
	}
}

func TestConnectorListShowsIdentity(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	if _, err := db.PutConnector(t.Context(), "company", "google", "me@example.com", nil, struct{}{}); err != nil {
		t.Fatal(err)
	}
	a := &app{db: db}
	var out bytes.Buffer
	if err := a.connectorList(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "IDENTITY") || !strings.Contains(out.String(), "company") {
		t.Fatalf("list = %s", out.String())
	}
}

func TestAnUnknownConnectorIsNamed(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	a := &app{db: db, google: &connector.Google{Store: db}}
	const ref = "google:typo@example.com"
	for name, err := range map[string]error{
		"remove": a.connectorRemove(t.Context(), []string{ref}, io.Discard),
		"verify": a.google.Verify(t.Context(), ref),
	} {
		if err == nil || !strings.Contains(err.Error(), ref) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// cli runs one command against db and returns its output.
func cli(t *testing.T, a *app, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	var err error
	rest := args[2:]
	switch strings.Join(args[:2], " ") {
	case "subscription add":
		err = a.subscriptionAdd(t.Context(), rest, &out)
	case "subscription list":
		err = a.subscriptionList(t.Context(), rest, &out)
	case "subscription update":
		err = a.subscriptionUpdate(t.Context(), rest, &out)
	default:
		err = a.subscriptionSetStatus(t.Context(), args[1], rest, &out)
	}
	return out.String(), err
}

func TestSubscriptionCommands(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	ctx := t.Context()
	for identity, account := range map[string]string{"personal": "me@example.com", "company": "work@example.com"} {
		if _, err := db.PutConnector(ctx, identity, "google", account, nil, struct{}{}); err != nil {
			t.Fatal(err)
		}
	}
	a := &app{db: db, google: &connector.Google{Store: db}}
	must := func(want string, args ...string) {
		t.Helper()
		out, err := cli(t, a, args...)
		if err != nil || !strings.Contains(out, want) {
			t.Fatalf("%v: %q, %v", args, out, err)
		}
	}
	fails := func(want string, args ...string) {
		t.Helper()
		if _, err := cli(t, a, args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%v: err = %v, want %q", args, err, want)
		}
	}
	add := []string{"subscription", "add", "--identity", "personal", "--slug", "billing", "--account", "me@example.com",
		"--label", "Label_1", "--trigger", "gmail-billing"}
	must("Added personal:billing (active, version 1)", add...)
	fails("already exists", add...)
	fails("belongs to identity company", "subscription", "add", "--identity", "personal", "--slug", "work",
		"--account", "work@example.com", "--label", "L", "--trigger", "t")
	fails("no google connector", "subscription", "add", "--identity", "personal", "--slug", "x",
		"--account", "nobody@example.com", "--label", "L", "--trigger", "t")
	fails("--label is required", "subscription", "add", "--identity", "personal", "--slug", "x",
		"--account", "me@example.com", "--trigger", "t")
	fails("--slug", "subscription", "add", "--identity", "personal", "--slug", "Bad", "--account", "me@example.com",
		"--label", "L", "--trigger", "t")

	must("version 2", "subscription", "update", "personal:billing", "--label", "Label_2", "--if-version", "1")
	fails("not 1", "subscription", "update", "personal:billing", "--label", "Label_3", "--if-version", "1")
	fails("no subscription", "subscription", "update", "personal:nothing", "--label", "L")
	must("personal:billing is disabled (version 3)", "subscription", "disable", "personal:billing")
	must("personal:billing is active (version 4)", "subscription", "enable", "personal:billing")
	must(`{"label":"Label_2"}`, "subscription", "list", "--identity", "personal")

	must("personal:billing is archived", "subscription", "archive", "personal:billing")
	if out, _ := cli(t, a, "subscription", "list"); strings.Contains(out, "personal:billing") {
		t.Fatalf("archived listed: %s", out)
	}
	must("archived", "subscription", "list", "--all")
	must("Added personal:billing", add...)
}

func TestSinkCommands(t *testing.T) {
	db := storetest.Open(t, storetest.DSN(t))
	a := &app{db: db}
	ctx := t.Context()
	var out bytes.Buffer
	if err := a.sinkSet(ctx, []string{"huginn", "--identity", "personal", "--trigger", "gmail-billing",
		"--url", "https://huginn.example"}, strings.NewReader("tok3n\n"), &out); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]string{
		{"huginn", "--identity", "personal", "--trigger", "Bad", "--url", "https://h"},
		{"huginn", "--identity", "", "--trigger", "t", "--url", "https://h"},
		{"huginn", "--identity", "personal", "--trigger", "t", "--url", "ftp://h"},
	} {
		if err := a.sinkSet(ctx, bad, strings.NewReader("x\n"), io.Discard); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
	out.Reset()
	if err := a.sinkList(ctx, &out); err != nil || !strings.Contains(out.String(), "personal  gmail-billing  huginn  https://huginn.example") ||
		strings.Contains(out.String(), "tok3n") {
		t.Fatalf("list = %q, %v", out.String(), err)
	}
	if _, token, err := db.SinkToken(ctx, "personal", "gmail-billing"); err != nil || token != "tok3n" {
		t.Fatalf("token = %q, %v", token, err)
	}
	if err := a.sinkRemove(ctx, []string{"huginn", "--identity", "personal", "--trigger", "gmail-billing"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := a.sinkList(ctx, &out); err != nil || !strings.Contains(out.String(), "Shadow mode") {
		t.Fatalf("list = %q, %v", out.String(), err)
	}
}
