// Package gmail is a thin client for the Gmail REST calls M0 needs. Everything works
// with the gmail.metadata scope, which rejects the q search parameter, so filtering is
// by label only.
package gmail

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"
)

var (
	// ErrHistoryExpired means the stored historyId fell out of Gmail's history window.
	ErrHistoryExpired = errors.New("gmail: history cursor expired")
	ErrNotFound       = errors.New("gmail: not found")
)

type HTTPError struct {
	Status int
	Reason string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("gmail: HTTP %d %s", e.Status, e.Reason) }

type Client struct {
	BaseURL    string
	HTTP       *http.Client
	Token      func(context.Context) (string, error)
	Invalidate func()
	// Retries after the first attempt for rate limits, 5xx and transport errors.
	Retries int
	Delay   func(attempt int) time.Duration
}

type Message struct {
	ID           string   `json:"id"`
	ThreadID     string   `json:"threadId"`
	LabelIDs     []string `json:"labelIds"`
	InternalDate string   `json:"internalDate"`
}

type History struct {
	ID            string `json:"id"`
	MessagesAdded []struct {
		Message Message `json:"message"`
	} `json:"messagesAdded"`
	LabelsAdded []struct {
		Message  Message  `json:"message"`
		LabelIDs []string `json:"labelIds"`
	} `json:"labelsAdded"`
}

// Profile returns the mailbox's current historyId.
func (c *Client) Profile(ctx context.Context) (string, error) {
	var body struct {
		HistoryID string `json:"historyId"`
	}
	return body.HistoryID, c.get(ctx, "/profile", nil, &body)
}

// History lists every record after start that touches label, following all pages, and
// returns the mailbox historyId to store as the next cursor.
func (c *Client) History(ctx context.Context, start, label string) ([]History, string, error) {
	q := url.Values{
		"startHistoryId": {start},
		"labelId":        {label},
		"historyTypes":   {"messageAdded", "labelAdded"},
		"maxResults":     {"500"},
	}
	var all []History
	for {
		var body struct {
			History       []History `json:"history"`
			HistoryID     string    `json:"historyId"`
			NextPageToken string    `json:"nextPageToken"`
		}
		if err := c.get(ctx, "/history", q, &body); err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, "", ErrHistoryExpired
			}
			return nil, "", err
		}
		all = append(all, body.History...)
		if body.NextPageToken == "" {
			return all, body.HistoryID, nil
		}
		q.Set("pageToken", body.NextPageToken)
	}
}

// Messages returns one page of messages carrying label, newest first (ids only).
func (c *Client) Messages(ctx context.Context, label, pageToken string) ([]Message, string, error) {
	q := url.Values{"labelIds": {label}, "maxResults": {"100"}}
	if pageToken != "" {
		q.Set("pageToken", pageToken)
	}
	var body struct {
		Messages      []Message `json:"messages"`
		NextPageToken string    `json:"nextPageToken"`
	}
	err := c.get(ctx, "/messages", q, &body)
	return body.Messages, body.NextPageToken, err
}

// Message returns one message's metadata (ids, labels, internalDate), never its body.
func (c *Client) Message(ctx context.Context, id string) (Message, error) {
	var m Message
	return m, c.get(ctx, "/messages/"+url.PathEscape(id), url.Values{"format": {"metadata"}}, &m)
}

func (c *Client) get(ctx context.Context, path string, q url.Values, out any) error {
	u := c.BaseURL + "/gmail/v1/users/me" + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	reauthed := false
	for attempt := 0; ; attempt++ {
		err := c.once(ctx, u, out)
		var he *HTTPError
		switch {
		case err == nil, errors.Is(err, ErrNotFound), ctx.Err() != nil:
			return err
		case errors.As(err, &he) && he.Status == http.StatusUnauthorized && !reauthed:
			reauthed = true
			c.Invalidate()
			attempt--
			continue
		case !retryable(err) || attempt >= c.Retries:
			return err
		}
		select {
		case <-time.After(c.delay(attempt)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *Client) delay(attempt int) time.Duration {
	if c.Delay != nil {
		return c.Delay(attempt)
	}
	return time.Duration(500<<attempt) * time.Millisecond
}

func (c *Client) once(ctx context.Context, u string, out any) error {
	token, err := c.Token(ctx)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return &transportError{err}
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 32<<20))
	if err != nil {
		return &transportError{err}
	}
	switch res.StatusCode {
	case http.StatusOK:
		return json.Unmarshal(raw, out)
	case http.StatusNotFound:
		return ErrNotFound
	}
	return &HTTPError{Status: res.StatusCode, Reason: reason(raw)}
}

type transportError struct{ error }

func (e *transportError) Unwrap() error { return e.error }

var rateLimitReasons = []string{"rateLimitExceeded", "userRateLimitExceeded"}

// Gmail reports per-user rate limits as 403 with a reason; other 403s are final.
func retryable(err error) bool {
	var te *transportError
	if errors.As(err, &te) {
		return true
	}
	var he *HTTPError
	if !errors.As(err, &he) {
		return false
	}
	switch he.Status {
	case 403:
		return slices.Contains(rateLimitReasons, he.Reason)
	case 408, 429, 500, 502, 503, 504:
		return true
	}
	return false
}

func reason(raw []byte) string {
	var body struct {
		Error struct {
			Status string `json:"status"`
			Errors []struct {
				Reason string `json:"reason"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &body) != nil {
		return ""
	}
	if len(body.Error.Errors) > 0 {
		return body.Error.Errors[0].Reason
	}
	return body.Error.Status
}
