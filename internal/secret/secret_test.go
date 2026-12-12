package secret

import (
	"strings"
	"testing"
)

func TestRoundTripAndLabelBinding(t *testing.T) {
	b, err := Open(NewKey())
	if err != nil {
		t.Fatal(err)
	}
	sealed := b.Seal("connector:a", []byte("refresh-token"))
	if strings.Contains(sealed, "refresh-token") {
		t.Fatal("plaintext visible")
	}
	if got, err := b.Open("connector:a", sealed); err != nil || string(got) != "refresh-token" {
		t.Fatalf("open = %q, %v", got, err)
	}
	if _, err := b.Open("connector:b", sealed); err == nil {
		t.Fatal("a value moved to another row must not open")
	}
	other, _ := Open(NewKey())
	if _, err := other.Open("connector:a", sealed); err == nil {
		t.Fatal("a different key must not open the value")
	}
}

func TestRejectsBadKeys(t *testing.T) {
	for _, k := range []string{"", "not base64!", "c2hvcnQ="} {
		if _, err := Open(k); err == nil {
			t.Errorf("key %q accepted", k)
		}
	}
}
