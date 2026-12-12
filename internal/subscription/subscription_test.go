package subscription

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const account = "me@example.com"

var filterKeys = map[string]string{"gmail": "label"}

func note(lines ...string) []byte {
	return []byte("---\n" + strings.Join(lines, "\n") + "\n---\nNotes for people.\n")
}

var valid = []string{"id: billing", "source: gmail", "account: " + account, "label: Label_billing", "trigger: gmail-billing", "tags: [gna]"}

func parse(t *testing.T, lines ...string) (Subscription, error) {
	t.Helper()
	m, err := Frontmatter(note(lines...))
	if err != nil {
		t.Fatal(err)
	}
	return FromMap(m, filterKeys)
}

func without(key string) []string {
	var out []string
	for _, l := range valid {
		if !strings.HasPrefix(l, key+":") {
			out = append(out, l)
		}
	}
	return out
}

func TestValidNote(t *testing.T) {
	s, err := parse(t, valid...)
	if err != nil || s != (Subscription{ID: "billing", Source: "gmail", Account: account, Filter: "Label_billing", Trigger: "gmail-billing"}) {
		t.Fatalf("got %+v, %v", s, err)
	}
}

func TestMalformedFrontmatter(t *testing.T) {
	for text, want := range map[string]string{
		"id: billing\n":             "no frontmatter block",
		"---\nid: [unclosed\n---\n": "invalid YAML",
		"---\n- a\n---\n":           "frontmatter must be a mapping",
		"---\nid: a\nid: b\n---\n":  "invalid YAML",
	} {
		if _, err := Frontmatter([]byte(text)); err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%q: err = %v, want %q", text, err, want)
		}
	}
}

func TestInvalidFields(t *testing.T) {
	for _, c := range []struct {
		lines []string
		want  string
	}{
		{without("label"), "missing label"},
		{append(valid, "lable: x"), "unknown keys: lable"},
		{without("source"), "missing source"},
		{append(without("source"), "source: imap"), "unknown source imap"},
		{append(without("id"), "id: Bad Id"), "id must match"},
		{append(without("label"), "label: 123"), "label must be a non-empty string"},
		{append(valid, "enabled: maybe"), "enabled must be true or false"},
	} {
		if _, err := parse(t, c.lines...); err == nil || !strings.HasPrefix(err.Error(), c.want) {
			t.Errorf("%v: err = %v, want %q", c.lines, err, c.want)
		}
	}
	if _, err := parse(t, append(valid, "enabled: false")...); !errors.Is(err, ErrDisabled) {
		t.Errorf("enabled: false gave %v", err)
	}
}

func TestIdentityCannotBeDeclaredInFrontmatter(t *testing.T) {
	if _, err := parse(t, append(valid, "identity: company")...); err == nil || !strings.Contains(err.Error(), "unknown keys: identity") {
		t.Fatalf("err = %v", err)
	}
}

func TestDirectorySuppliesTrustedIdentity(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "billing.md"), note(valid...), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := (Directory{Path: dir, Identity: "company"}).List(t.Context())
	if err != nil || len(entries) != 1 || entries[0].Identity != "company" || entries[0].Err != nil {
		t.Fatalf("entries = %+v, %v", entries, err)
	}
}
