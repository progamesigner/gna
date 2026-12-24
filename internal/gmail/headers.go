package gmail

import (
	"io"
	"mime"
	"net/mail"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/encoding/htmlindex"
	api "google.golang.org/api/gmail/v1"

	"github.com/progamesigner/gna/internal/store"
)

// detailHeaders are the only headers Gná asks Gmail for.
var detailHeaders = []string{"From", "Subject", "Auto-Submitted", "X-Autoreply", "X-Autorespond", "Precedence"}

// maxHeader bounds a sender or subject, in characters; the event table refuses longer ones.
const maxHeader = 500

var words = mime.WordDecoder{CharsetReader: func(charset string, in io.Reader) (io.Reader, error) {
	enc, err := htmlindex.Get(charset)
	if err != nil {
		return nil, err
	}
	return enc.NewDecoder().Reader(in), nil
}}

// details reads what an event says about a message. Whoever sent the mail chose the
// headers, so any value must give some result. The date is Gmail's own, not the Date header.
func details(m *api.Message) store.Details {
	d := store.Details{AutoReply: store.AutoReplyUnknown}
	if m.InternalDate > 0 {
		d.ReceivedAt = time.UnixMilli(m.InternalDate)
	}
	if m.Payload == nil || len(m.Payload.Headers) == 0 {
		return d
	}
	headers := map[string][]string{}
	for _, h := range m.Payload.Headers {
		name := strings.ToLower(h.Name)
		headers[name] = append(headers[name], h.Value)
	}
	if from := headers["from"]; len(from) > 0 {
		d.Sender = sender(from[0])
	}
	if subject := headers["subject"]; len(subject) > 0 {
		d.Subject = bound(clean(decode(subject[0])), maxHeader)
	}
	d.AutoReply = autoReply(headers)
	return d
}

// autoReply is yes only for headers that mean a reply. Auto-Submitted: auto-generated also
// marks other automatic mail, which may carry a person's words, so that stays unknown.
func autoReply(headers map[string][]string) string {
	answer := store.AutoReplyNo
	for _, v := range headers["auto-submitted"] {
		switch token(v) {
		case "auto-replied":
			return store.AutoReplyYes
		case "no":
		default:
			answer = store.AutoReplyUnknown
		}
	}
	for _, name := range []string{"x-autoreply", "x-autorespond"} {
		for _, v := range headers[name] {
			if token(v) != "no" {
				return store.AutoReplyYes
			}
		}
	}
	for _, v := range headers["precedence"] {
		if token(v) == "auto_reply" {
			return store.AutoReplyYes
		}
	}
	return answer
}

// token is a header value without its parameters and comments, in lower case.
func token(v string) string {
	if i := strings.IndexAny(v, ";("); i >= 0 {
		v = v[:i]
	}
	return strings.ToLower(strings.TrimSpace(v))
}

// sender is `name <address>`, or the bare address without a name. The name loses its angle
// brackets, so it cannot pass for the address, and is cut first, so the address stays.
func sender(from string) string {
	a, err := (&mail.AddressParser{WordDecoder: &words}).Parse(from)
	if err != nil {
		return bound(clean(decode(from)), maxHeader)
	}
	address := clean(a.Address)
	name := clean(strings.NewReplacer("<", "", ">", "").Replace(a.Name))
	room := maxHeader - len([]rune(address)) - len(" <>")
	if name == "" || room <= 0 {
		return bound(address, maxHeader)
	}
	return bound(name, room) + " <" + address + ">"
}

func decode(v string) string {
	if decoded, err := words.DecodeHeader(v); err == nil {
		return decoded
	}
	return v
}

// clean makes text valid UTF-8 on one line, without control characters or the invisible
// ones that reorder or hide text. It keeps the joiners that some scripts and emoji need.
func clean(v string) string {
	v = strings.Map(func(r rune) rune {
		switch {
		case unicode.IsSpace(r):
			return ' '
		case unicode.IsControl(r), unicode.Is(unicode.Cf, r) && r != '\u200c' && r != '\u200d':
			return -1
		}
		return r
	}, strings.ToValidUTF8(v, "\ufffd"))
	return strings.Join(strings.Fields(v), " ")
}

func bound(v string, n int) string {
	if r := []rune(v); len(r) > n {
		return strings.TrimSpace(string(r[:n]))
	}
	return v
}
