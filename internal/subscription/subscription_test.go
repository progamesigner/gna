package subscription

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSlugs(t *testing.T) {
	for _, ok := range []string{"personal", "company_1", "company-1", "a", strings.Repeat("a", 64)} {
		if err := ValidateSlug(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Company", "company:other", "-a", "a b", strings.Repeat("a", 65)} {
		if ValidateSlug(bad) == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestSpecRoundTripsOnlyItsOwnKey(t *testing.T) {
	spec, err := EncodeSpec("label", "Label_1")
	if err != nil || string(spec) != `{"label":"Label_1"}` {
		t.Fatalf("spec = %s, %v", spec, err)
	}
	if f, err := DecodeSpec(spec, SpecVersion, "label"); err != nil || f != "Label_1" {
		t.Fatalf("filter = %q, %v", f, err)
	}
	for name, tc := range map[string]struct {
		spec    string
		version int
	}{
		"other key":   {`{"folder":"x"}`, SpecVersion},
		"extra key":   {`{"label":"x","q":"from:me"}`, SpecVersion},
		"empty":       {`{"label":""}`, SpecVersion},
		"not object":  {`["label"]`, SpecVersion},
		"new version": {`{"label":"x"}`, SpecVersion + 1},
	} {
		if _, err := DecodeSpec(json.RawMessage(tc.spec), tc.version, "label"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := EncodeSpec("label", ""); err == nil {
		t.Error("empty filter accepted")
	}
}

func TestRouteNeedsExactlyATrigger(t *testing.T) {
	route, err := EncodeRoute("gmail-billing")
	if err != nil {
		t.Fatal(err)
	}
	if r, err := DecodeRoute(route); err != nil || r.Trigger != "gmail-billing" {
		t.Fatalf("route = %+v, %v", r, err)
	}
	for _, bad := range []string{`{}`, `{"trigger":"Bad"}`, `{"trigger":"t","url":"x"}`} {
		if _, err := DecodeRoute(json.RawMessage(bad)); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// The hash ignores JSON formatting but changes with anything the cursor depends on.
func TestSpecHash(t *testing.T) {
	base, _ := SpecHash("gmail", 1, json.RawMessage(`{"label":"A"}`), 1)
	same, _ := SpecHash("gmail", 1, json.RawMessage(`{ "label" : "A" }`), 1)
	if base != same || len(base) != 64 {
		t.Fatalf("hash %s vs %s", base, same)
	}
	for name, h := range map[string]func() (string, error){
		"source":    func() (string, error) { return SpecHash("calendar", 1, json.RawMessage(`{"label":"A"}`), 1) },
		"connector": func() (string, error) { return SpecHash("gmail", 2, json.RawMessage(`{"label":"A"}`), 1) },
		"spec":      func() (string, error) { return SpecHash("gmail", 1, json.RawMessage(`{"label":"B"}`), 1) },
		"version":   func() (string, error) { return SpecHash("gmail", 1, json.RawMessage(`{"label":"A"}`), 2) },
	} {
		if got, err := h(); err != nil || got == base {
			t.Errorf("%s change kept the hash: %v", name, err)
		}
	}
}

func TestUnknownSource(t *testing.T) {
	if _, err := FilterKey(map[string]string{"gmail": "label"}, "drive"); err == nil || !strings.Contains(err.Error(), "gmail") {
		t.Fatalf("err = %v", err)
	}
}
