// Package fakegmail is one Google account's in-memory Gmail mailbox behind httptest, for
// tests. It models what Gná uses: profile, labels, history (paged, with expiry), message
// list and metadata, the OAuth token endpoint (authorization code and refresh), userinfo,
// injected failures and expired access tokens.
package fakegmail

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/progamesigner/gna/internal/gmail"
)

type message struct {
	id, thread string
	labels     []string
	date       int64
	headers    [][2]string
	// status, when set, is what messages.get answers instead of the message.
	status int
}

type record struct {
	id      int64
	label   bool
	message string
	added   []string
}

type failure struct {
	status int
	body   any
}

// WatchCall records one POST /gmail/v1/users/me/watch request received by the fake.
type WatchCall struct {
	TopicName           string
	LabelIds            []string
	LabelFilterBehavior string
	At                  time.Time
}

type Server struct {
	*httptest.Server
	// RefreshToken is the only refresh token the token endpoint accepts, and the one it
	// issues for Code.
	RefreshToken string
	// Code is the only authorization code the token endpoint accepts.
	Code string
	// Email is the account's address, as userinfo reports it.
	Email string
	// Scopes are what the account granted, as the token endpoint reports them.
	Scopes []string
	// Labels maps label ids to names; an id equal to its name is a system label.
	Labels map[string]string

	mu              sync.Mutex
	historyID       int64
	seq             int
	messages        map[string]*message
	history         []record
	expiredBefore   int64
	pageSize        int
	repeatPage      bool
	failures        []failure
	tokensIssued    int
	expiredTokens   map[string]bool
	watchTTL        time.Duration
	watchExpiration time.Time
	watchStatus     int
	watchCalls      []WatchCall
	watchAttempts   int
	watchLabels     []string
	watchExpiresAt  time.Time
	pushPaused      bool
	onChange        func(email string, historyID int64)
}

func New(t testing.TB) *Server {
	s := &Server{
		RefreshToken:  "good-refresh",
		Code:          "good-code",
		Email:         "me@example.com",
		Scopes:        []string{"https://www.googleapis.com/auth/gmail.metadata", "openid", "https://www.googleapis.com/auth/userinfo.email"},
		Labels:        map[string]string{"INBOX": "INBOX"},
		historyID:     1000,
		messages:      map[string]*message{},
		pageSize:      2,
		expiredTokens: map[string]bool{},
		watchTTL:      7 * 24 * time.Hour,
	}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.Close)
	return s
}

// Client is a Gmail client for this server with a fixed token and no retry delay.
func (s *Server) Client() *gmail.Client {
	return &gmail.Client{
		BaseURL:    s.URL,
		HTTP:       s.Server.Client(),
		Token:      func(context.Context) (string, error) { return "token", nil },
		Invalidate: func() {},
		Retries:    3,
		Delay:      func(int) time.Duration { return 0 },
	}
}

// Add delivers a message and returns its id. An empty thread starts a new one; a zero
// date means now.
func (s *Server) Add(thread string, labels []string, date time.Time) string {
	s.mu.Lock()
	s.seq++
	id := fmt.Sprintf("m%06d", s.seq)
	if date.IsZero() {
		date = time.Now()
	}
	if thread == "" {
		thread = id
	}
	s.historyID++
	s.messages[id] = &message{id: id, thread: thread, labels: slices.Clone(labels), date: date.UnixMilli()}
	s.history = append(s.history, record{id: s.historyID, message: id})
	notify, email, hid := s.pushLocked(labels)
	s.mu.Unlock()
	if notify != nil {
		notify(email, hid)
	}
	return id
}

// SetHeaders gives a message its headers, as name and value pairs in order.
func (s *Server) SetHeaders(id string, headers ...[2]string) {
	s.mu.Lock()
	s.messages[id].headers = headers
	s.mu.Unlock()
}

// FailMessage makes every messages.get of one message answer status, until status is 0.
func (s *Server) FailMessage(id string, status int) {
	s.mu.Lock()
	s.messages[id].status = status
	s.mu.Unlock()
}

func (s *Server) AddLabel(id, label string) {
	s.mu.Lock()
	s.historyID++
	m := s.messages[id]
	if !slices.Contains(m.labels, label) {
		m.labels = append(m.labels, label)
	}
	s.history = append(s.history, record{id: s.historyID, label: true, message: id, added: []string{label}})
	notify, email, hid := s.pushLocked([]string{label})
	s.mu.Unlock()
	if notify != nil {
		notify(email, hid)
	}
}

// OnChange sets a callback invoked after Add or AddLabel when an unexpired watch covers
// at least one of the changed labels and push is not paused.
func (s *Server) OnChange(fn func(email string, historyID int64)) {
	s.mu.Lock()
	s.onChange = fn
	s.mu.Unlock()
}

// PausePush stops or resumes OnChange notifications without cancelling the watch.
func (s *Server) PausePush(paused bool) {
	s.mu.Lock()
	s.pushPaused = paused
	s.mu.Unlock()
}

// SetWatchTTL sets the lifetime returned by users.watch (default 7 days).
func (s *Server) SetWatchTTL(d time.Duration) {
	s.mu.Lock()
	s.watchTTL = d
	s.watchExpiration = time.Time{}
	s.mu.Unlock()
}

// SetWatchExpiration fixes the exact expiration timestamp returned by users.watch.
func (s *Server) SetWatchExpiration(t time.Time) {
	s.mu.Lock()
	s.watchExpiration = t
	s.mu.Unlock()
}

// FailWatch makes users.watch return status until status is 0.
func (s *Server) FailWatch(status int) {
	s.mu.Lock()
	s.watchStatus = status
	s.mu.Unlock()
}

// WatchAttempts counts every users.watch request, including the refused ones.
func (s *Server) WatchAttempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watchAttempts
}

// WatchCalls returns a copy of all users.watch calls received so far.
func (s *Server) WatchCalls() []WatchCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.watchCalls)
}

func (s *Server) pushLocked(changedLabels []string) (func(string, int64), string, int64) {
	if s.onChange == nil || s.pushPaused || s.watchExpiresAt.IsZero() || !s.watchExpiresAt.After(time.Now()) {
		return nil, "", 0
	}
	if len(s.watchLabels) > 0 {
		matched := false
		for _, l := range changedLabels {
			if slices.Contains(s.watchLabels, l) {
				matched = true
				break
			}
		}
		if !matched {
			return nil, "", 0
		}
	}
	return s.onChange, s.Email, s.historyID
}

// ExpireHistory makes every history id up to now too old, so history.list answers 404.
func (s *Server) ExpireHistory() {
	s.mu.Lock()
	s.expiredBefore = s.historyID + 1
	s.mu.Unlock()
}

// FailNext makes the next n Gmail API calls answer status with body.
func (s *Server) FailNext(n, status int, body any) {
	s.mu.Lock()
	for range n {
		s.failures = append(s.failures, failure{status, body})
	}
	s.mu.Unlock()
}

func (s *Server) ExpireToken(token string) {
	s.mu.Lock()
	s.expiredTokens[token] = true
	s.mu.Unlock()
}

func (s *Server) TokensIssued() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokensIssued
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch r.URL.Path {
	case "/token":
		s.token(w, r)
		return
	case "/userinfo":
		s.userinfo(w)
		return
	}
	if len(s.failures) > 0 {
		f := s.failures[0]
		s.failures = s.failures[1:]
		reply(w, f.status, f.body)
		return
	}
	auth := r.Header.Get("Authorization")
	if len(auth) > 7 && s.expiredTokens[auth[7:]] {
		reply(w, 401, map[string]any{"error": map[string]any{"status": "UNAUTHENTICATED"}})
		return
	}
	q := r.URL.Query()
	const prefix = "/gmail/v1/users/me"
	switch path := r.URL.Path; {
	case path == prefix+"/profile":
		reply(w, 200, map[string]any{"historyId": strconv.FormatInt(s.historyID, 10)})
	case path == prefix+"/watch" && r.Method == http.MethodPost:
		s.watch(w, r)
	case path == prefix+"/stop" && r.Method == http.MethodPost:
		s.watchExpiresAt = time.Time{}
		s.watchLabels = nil
		w.WriteHeader(http.StatusNoContent)
	case path == prefix+"/history":
		s.listHistory(w, q.Get("startHistoryId"), q.Get("labelId"), q.Get("pageToken"))
	case path == prefix+"/labels":
		var labels []map[string]any
		for _, id := range slices.Sorted(maps.Keys(s.Labels)) {
			kind := "user"
			if id == s.Labels[id] {
				kind = "system"
			}
			labels = append(labels, map[string]any{"id": id, "name": s.Labels[id], "type": kind})
		}
		reply(w, 200, map[string]any{"labels": labels})
	case path == prefix+"/messages":
		s.listMessages(w, q.Get("labelIds"), q.Get("pageToken"))
	case len(path) > len(prefix+"/messages/"):
		if m, ok := s.messages[path[len(prefix+"/messages/"):]]; ok && m.status != 0 {
			reply(w, m.status, map[string]any{"error": map[string]any{"code": m.status}})
		} else if ok {
			body := render(m)
			var headers []any
			for _, h := range m.headers {
				if slices.ContainsFunc(q["metadataHeaders"], func(name string) bool { return strings.EqualFold(name, h[0]) }) {
					headers = append(headers, map[string]any{"name": h[0], "value": h[1]})
				}
			}
			body["payload"] = map[string]any{"headers": headers}
			reply(w, 200, body)
		} else {
			reply(w, 404, map[string]any{"error": map[string]any{"code": 404}})
		}
	default:
		reply(w, 404, nil)
	}
}

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	f := r.PostForm
	var refresh string
	switch {
	case f.Get("grant_type") == "refresh_token" && f.Get("refresh_token") == s.RefreshToken:
	case f.Get("grant_type") == "authorization_code" && f.Get("code") == s.Code && f.Get("code_verifier") != "":
		refresh = s.RefreshToken
	default:
		reply(w, 400, map[string]any{"error": "invalid_grant"})
		return
	}
	s.tokensIssued++
	body := map[string]any{"access_token": fmt.Sprintf("at-%d", s.tokensIssued), "expires_in": 3599,
		"scope": strings.Join(s.Scopes, " ")}
	if refresh != "" {
		body["refresh_token"] = refresh
	}
	reply(w, 200, body)
}

func (s *Server) userinfo(w http.ResponseWriter) {
	reply(w, 200, map[string]any{"email": s.Email, "email_verified": true})
}

func (s *Server) watch(w http.ResponseWriter, r *http.Request) {
	s.watchAttempts++
	if s.watchStatus != 0 {
		reply(w, s.watchStatus, map[string]any{"error": map[string]any{"code": s.watchStatus, "message": "watch failed"}})
		return
	}
	var req struct {
		TopicName           string   `json:"topicName"`
		LabelIds            []string `json:"labelIds"`
		LabelFilterBehavior string   `json:"labelFilterBehavior"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TopicName == "" {
		reply(w, 400, map[string]any{"error": map[string]any{"code": 400, "message": "topicName required"}})
		return
	}
	now := time.Now().UTC()
	exp := s.watchExpiration
	if exp.IsZero() {
		exp = now.Add(s.watchTTL)
	}
	s.watchCalls = append(s.watchCalls, WatchCall{
		TopicName:           req.TopicName,
		LabelIds:            slices.Clone(req.LabelIds),
		LabelFilterBehavior: req.LabelFilterBehavior,
		At:                  now,
	})
	s.watchLabels = slices.Clone(req.LabelIds)
	s.watchExpiresAt = exp
	reply(w, 200, map[string]any{
		"historyId":  strconv.FormatInt(s.historyID, 10),
		"expiration": strconv.FormatInt(exp.UnixMilli(), 10),
	})
}

func (s *Server) listHistory(w http.ResponseWriter, start, label, page string) {
	from, _ := strconv.ParseInt(start, 10, 64)
	if from < s.expiredBefore {
		reply(w, 404, map[string]any{"error": map[string]any{"code": 404, "status": "NOT_FOUND"}})
		return
	}
	var matching []record
	for _, h := range s.history {
		if h.id > from && slices.Contains(s.messages[h.message].labels, label) {
			matching = append(matching, h)
		}
	}
	offset, _ := strconv.Atoi(page)
	body := map[string]any{"historyId": strconv.FormatInt(s.historyID, 10)}
	var out []any
	for _, h := range matching[min(offset, len(matching)):min(offset+s.pageSize, len(matching))] {
		m := render(s.messages[h.message])
		if h.label {
			out = append(out, map[string]any{"id": strconv.FormatInt(h.id, 10),
				"labelsAdded": []any{map[string]any{"message": m, "labelIds": h.added}}})
		} else {
			out = append(out, map[string]any{"id": strconv.FormatInt(h.id, 10),
				"messagesAdded": []any{map[string]any{"message": m}}})
		}
	}
	if len(out) > 0 {
		body["history"] = out
	}
	if offset+s.pageSize < len(matching) {
		body["nextPageToken"] = strconv.Itoa(offset + s.pageSize)
	}
	reply(w, 200, body)
}

// RepeatFirstPage makes messages.list return its first page twice on each scan.
func (s *Server) RepeatFirstPage() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.repeatPage = true
}

func (s *Server) listMessages(w http.ResponseWriter, label, page string) {
	var all []*message
	for _, m := range s.messages {
		if slices.Contains(m.labels, label) {
			all = append(all, m)
		}
	}
	slices.SortFunc(all, func(a, b *message) int { return strings.Compare(b.id, a.id) })
	offset, _ := strconv.Atoi(page)
	var out []any
	for _, m := range all[min(offset, len(all)):min(offset+s.pageSize, len(all))] {
		out = append(out, map[string]any{"id": m.id, "threadId": m.thread})
	}
	body := map[string]any{"messages": out}
	if s.repeatPage && page == "" {
		body["nextPageToken"] = "0"
	} else if offset+s.pageSize < len(all) {
		body["nextPageToken"] = strconv.Itoa(offset + s.pageSize)
	}
	reply(w, 200, body)
}

func render(m *message) map[string]any {
	return map[string]any{"id": m.id, "threadId": m.thread, "labelIds": m.labels,
		"internalDate": strconv.FormatInt(m.date, 10)}
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
