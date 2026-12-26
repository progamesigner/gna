// Package gmail reads Gmail metadata using the Google API client.
package gmail

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"
	api "google.golang.org/api/gmail/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

var (
	ErrHistoryExpired = errors.New("gmail: history cursor expired")
	ErrNotFound       = errors.New("gmail: not found")
)

type HTTPError struct {
	Status int
	Reason string
}

func (e *HTTPError) Error() string { return fmt.Sprintf("gmail: HTTP %d %s", e.Status, e.Reason) }

func (e *HTTPError) rateLimited() bool {
	return e.Reason == "rateLimitExceeded" || e.Reason == "userRateLimitExceeded"
}

type Client struct {
	BaseURL    string
	HTTP       *http.Client
	Token      func(context.Context) (string, error)
	Invalidate func()
	Retries    int
	Delay      func(int) time.Duration
}

func request[T any](ctx context.Context, c *Client, do func(*api.Service) (T, error)) (T, error) {
	var zero T
	reauthed := false
	for attempt := 0; ; attempt++ {
		token, err := c.Token(ctx)
		if err != nil {
			return zero, err
		}
		var hc http.Client
		if c.HTTP != nil {
			hc = *c.HTTP
		}
		hc.Transport = &oauth2.Transport{Base: hc.Transport, Source: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token})}
		opts := []option.ClientOption{option.WithHTTPClient(&hc)}
		if c.BaseURL != "" {
			opts = append(opts, option.WithEndpoint(strings.TrimRight(c.BaseURL, "/")+"/"))
		}
		svc, err := api.NewService(ctx, opts...)
		if err != nil {
			return zero, err
		}
		result, err := do(svc)
		if err == nil {
			return result, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		var ge *googleapi.Error
		var transport *url.Error
		if errors.As(err, &ge) {
			reason := ""
			if len(ge.Errors) > 0 {
				reason = ge.Errors[0].Reason
			}
			he := &HTTPError{Status: ge.Code, Reason: reason}
			err = he
			switch ge.Code {
			case 404:
				return zero, ErrNotFound
			case 401:
				if reauthed || c.Invalidate == nil {
					return zero, err
				}
				c.Invalidate()
				reauthed = true
				attempt--
				continue
			case 403:
				if !he.rateLimited() {
					return zero, err
				}
			case 408, 429, 500, 502, 503, 504:
			default:
				return zero, err
			}
		} else if !errors.As(err, &transport) {
			return zero, err
		}
		if attempt >= c.Retries {
			return zero, err
		}
		delay := time.Duration(500<<attempt) * time.Millisecond
		if c.Delay != nil {
			delay = c.Delay(attempt)
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (c *Client) Profile(ctx context.Context) (string, error) {
	p, err := request(ctx, c, func(s *api.Service) (*api.Profile, error) { return s.Users.GetProfile("me").Context(ctx).Do() })
	if err != nil {
		return "", err
	}
	return strconv.FormatUint(p.HistoryId, 10), nil
}

func (c *Client) History(ctx context.Context, start, label string) ([]*api.History, string, error) {
	id, err := strconv.ParseUint(start, 10, 64)
	if err != nil {
		return nil, "", err
	}
	var all []*api.History
	page := ""
	for {
		r, err := request(ctx, c, func(s *api.Service) (*api.ListHistoryResponse, error) {
			return s.Users.History.List("me").StartHistoryId(id).LabelId(label).HistoryTypes("messageAdded", "labelAdded").MaxResults(500).PageToken(page).Context(ctx).Do()
		})
		if errors.Is(err, ErrNotFound) {
			return nil, "", ErrHistoryExpired
		}
		if err != nil {
			return nil, "", err
		}
		all = append(all, r.History...)
		page = r.NextPageToken
		if page == "" {
			if r.HistoryId == 0 {
				return all, start, nil
			}
			return all, strconv.FormatUint(r.HistoryId, 10), nil
		}
	}
}

func (c *Client) Messages(ctx context.Context, label, page string) ([]*api.Message, string, error) {
	r, err := request(ctx, c, func(s *api.Service) (*api.ListMessagesResponse, error) {
		return s.Users.Messages.List("me").LabelIds(label).MaxResults(100).PageToken(page).Context(ctx).Do()
	})
	if err != nil {
		return nil, "", err
	}
	return r.Messages, r.NextPageToken, nil
}

func (c *Client) Message(ctx context.Context, id string) (*api.Message, error) {
	return request(ctx, c, func(s *api.Service) (*api.Message, error) {
		return s.Users.Messages.Get("me", id).Format("metadata").MetadataHeaders(detailHeaders...).
			Fields("id,threadId,labelIds,internalDate,payload/headers").Context(ctx).Do()
	})
}

// Label is one Gmail label: Type is "system" (INBOX, SPAM…) or "user".
type Label struct {
	ID, Name, Type string
}

// Labels lists the account's labels, the ids that subscriptions filter on.
func (c *Client) Labels(ctx context.Context) ([]Label, error) {
	r, err := request(ctx, c, func(s *api.Service) (*api.ListLabelsResponse, error) {
		return s.Users.Labels.List("me").Context(ctx).Do()
	})
	if err != nil {
		return nil, err
	}
	out := make([]Label, 0, len(r.Labels))
	for _, l := range r.Labels {
		out = append(out, Label{ID: l.Id, Name: l.Name, Type: l.Type})
	}
	return out, nil
}

// WatchResult is the mailbox watch position and expiry returned by Gmail's users.watch.
type WatchResult struct {
	HistoryID  string
	Expiration time.Time
}

// Watch registers or renews a Gmail Pub/Sub watch on the mailbox for topic and labelIDs.
func (c *Client) Watch(ctx context.Context, topic string, labelIDs []string) (WatchResult, error) {
	req := &api.WatchRequest{TopicName: topic}
	if len(labelIDs) > 0 {
		req.LabelIds = labelIDs
		req.LabelFilterBehavior = "include"
	}
	r, err := request(ctx, c, func(s *api.Service) (*api.WatchResponse, error) {
		return s.Users.Watch("me", req).Context(ctx).Do()
	})
	if err != nil {
		return WatchResult{}, err
	}
	if r.Expiration <= 0 {
		return WatchResult{}, errors.New("gmail: watch response missing expiration")
	}
	return WatchResult{
		HistoryID:  strconv.FormatUint(r.HistoryId, 10),
		Expiration: time.UnixMilli(r.Expiration).UTC(),
	}, nil
}

// StopWatch asks Gmail to stop sending push notifications for the mailbox.
func (c *Client) StopWatch(ctx context.Context) error {
	_, err := request(ctx, c, func(s *api.Service) (struct{}, error) {
		return struct{}{}, s.Users.Stop("me").Context(ctx).Do()
	})
	return err
}
