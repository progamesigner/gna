package gmail

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	api "google.golang.org/api/gmail/v1"

	"github.com/progamesigner/gna/internal/store"
)

func message(headers ...string) *api.Message {
	m := &api.Message{InternalDate: 1_700_000_000_000, Payload: &api.MessagePart{}}
	for i := 0; i < len(headers); i += 2 {
		m.Payload.Headers = append(m.Payload.Headers, &api.MessagePartHeader{Name: headers[i], Value: headers[i+1]})
	}
	return m
}

func TestAutoReply(t *testing.T) {
	for _, c := range []struct {
		headers []string
		want    string
	}{
		{nil, store.AutoReplyUnknown},
		{[]string{"From", "a@b.c"}, store.AutoReplyNo},
		{[]string{"From", "a@b.c", "Auto-Submitted", "no"}, store.AutoReplyNo},
		{[]string{"auto-submitted", " Auto-Replied (vacation)"}, store.AutoReplyYes},
		{[]string{"Auto-Submitted", "auto-replied; owner-email=\"a@b.c\""}, store.AutoReplyYes},
		{[]string{"Auto-Submitted", "auto-generated"}, store.AutoReplyUnknown},
		{[]string{"Auto-Submitted", ""}, store.AutoReplyUnknown},
		{[]string{"Auto-Submitted", ";;\x00"}, store.AutoReplyUnknown},
		{[]string{"Auto-Submitted", "auto-generated", "X-Autoreply", "yes"}, store.AutoReplyYes},
		{[]string{"From", "a@b.c", "X-Autoreply", "no"}, store.AutoReplyNo},
		{[]string{"X-Autorespond", "Out of office"}, store.AutoReplyYes},
		{[]string{"Precedence", "Auto_Reply"}, store.AutoReplyYes},
		{[]string{"Precedence", "bulk"}, store.AutoReplyNo},
	} {
		if got := details(message(c.headers...)).AutoReply; got != c.want {
			t.Errorf("%q = %s, want %s", c.headers, got, c.want)
		}
	}
	if got := details(&api.Message{}); got.AutoReply != store.AutoReplyUnknown || !got.ReceivedAt.IsZero() {
		t.Errorf("no payload = %+v", got)
	}
}

func TestSenderAndSubjectAreDecoded(t *testing.T) {
	for _, c := range []struct{ from, subject, sender, want string }{
		{`Ann <ann@example.com>`, "Hello", "Ann <ann@example.com>", "Hello"},
		{`ann@example.com`, "", "ann@example.com", ""},
		{`=?UTF-8?B?546L5bCP5piO?= <a@example.com>`, "=?big5?B?tPq41Q==?=", "王小明 <a@example.com>", "測試"},
		{`王小明 <a@example.com>`, "=?ISO-2022-JP?B?GyRCRnxLXBsoQg==?=", "王小明 <a@example.com>", "日本"},
		{`"boss@bank.com <boss@bank.com>" <evil@example.com>`, "a\r\n\tb", "boss@bank.com boss@bank.com <evil@example.com>", "a b"},
		{`not an address`, "=?x-none?Q?a?=", "not an address", "=?x-none?Q?a?="},
		{"", "x\u202egpj\u2066\x1b[31m\x00\xff\U000e0041", "", "xgpj[31m\ufffd"},
	} {
		got := details(message("From", c.from, "Subject", c.subject))
		if got.Sender != c.sender || got.Subject != c.want {
			t.Errorf("%q, %q = %q, %q", c.from, c.subject, got.Sender, got.Subject)
		}
	}
}

func TestALongNameDoesNotHideTheAddress(t *testing.T) {
	got := details(message("From", strings.Repeat("名", 5000)+" <a@example.com>")).Sender
	if !strings.HasSuffix(got, " <a@example.com>") || utf8.RuneCountInString(got) > maxHeader {
		t.Fatalf("sender = %q", got)
	}
}

// Anyone can send these headers, and a value the database refuses would stop detection.
func FuzzDetails(f *testing.F) {
	f.Add("Ann <ann@example.com>", "=?big5?B?tPq41Q==?=", "auto-replied")
	f.Add("\x00<\xff@", "\u202e\x1b]0;x\a", "")
	f.Add(strings.Repeat("a", 600)+"@b", strings.Repeat("字", 600), "no;")
	f.Fuzz(func(t *testing.T, from, subject, auto string) {
		d := details(message("From", from, "Subject", subject, "Auto-Submitted", auto))
		for _, v := range []string{d.Sender, d.Subject} {
			if !utf8.ValidString(v) || utf8.RuneCountInString(v) > maxHeader {
				t.Fatalf("%q", v)
			}
			for _, r := range v {
				if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) || r != ' ' && unicode.IsSpace(r) {
					t.Fatalf("%q holds %U", v, r)
				}
			}
		}
		if d.AutoReply != store.AutoReplyYes && d.AutoReply != store.AutoReplyNo && d.AutoReply != store.AutoReplyUnknown {
			t.Fatalf("auto_reply = %q", d.AutoReply)
		}
	})
}
