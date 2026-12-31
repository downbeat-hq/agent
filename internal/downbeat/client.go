// Package downbeat is a small client for the parts of the Downbeat API the
// agent uses: syncing a cluster's CronJobs and pinging checks.
//
// API reference: https://app.downbeat.sh/docs/api
package downbeat

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// CronJob is one CronJob as the sync endpoint takes it.
type CronJob struct {
	Namespace         string  `json:"namespace"`
	Name              string  `json:"name"`
	Schedule          string  `json:"schedule"`
	TimeZone          string  `json:"time_zone,omitempty"`
	Suspended         bool    `json:"suspended"`
	CheckName         *string `json:"check_name,omitempty"`
	GraceSeconds      *int64  `json:"grace_seconds,omitempty"`
	MaxRuntimeSeconds *int64  `json:"max_runtime_seconds,omitempty"`
}

// SyncRequest is the body of POST /api/v1/agent/sync.
type SyncRequest struct {
	Cluster      string    `json:"cluster"`
	AgentVersion string    `json:"agent_version"`
	Namespaces   []string  `json:"namespaces,omitempty"`
	CronJobs     []CronJob `json:"cronjobs"`
	AlertEmails  []string  `json:"alert_emails,omitempty"`
	ChannelIDs   []int64   `json:"channel_ids,omitempty"`
	// SyncInterval is how often the agent syncs: 30 to 86400. Downbeat tells
	// from it when the agent has gone silent.
	SyncInterval int64 `json:"sync_interval_seconds,omitempty"`
}

// Check is the part of a check the agent needs.
type Check struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Status     string     `json:"status"`
	PingURL    string     `json:"ping_url"`
	LastPingAt *time.Time `json:"last_ping_at"`
	Kubernetes *struct {
		Cluster   string `json:"cluster"`
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
	} `json:"kubernetes"`
}

// Skipped is a CronJob that got no check.
type Skipped struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Reason    string `json:"reason"`
}

// SyncResult is the answer to a sync.
type SyncResult struct {
	Cluster struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"cluster"`
	Checks  []Check   `json:"checks"`
	Skipped []Skipped `json:"skipped"`
	Created int       `json:"created"`
	Updated int       `json:"updated"`
	Deleted int       `json:"deleted"`
}

// Client talks to one Downbeat server with one API key.
type Client struct {
	BaseURL   string // e.g. https://app.downbeat.sh
	APIKey    string
	UserAgent string
	HTTP      *http.Client // nil: one of its own

	once  sync.Once
	stale atomic.Bool // a request failed: do not trust open connections
}

// APIError is an answer other than success. Permanent errors (4xx other
// than 403, 408 and 429) are not worth retrying unchanged. Downbeat never
// answers a ping with 403: that comes from something in between, such as a
// proxy or a firewall, and passes like an outage.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("downbeat: %d: %s", e.Status, e.Message) }

// Permanent reports whether retrying the same request cannot help.
func (e *APIError) Permanent() bool {
	switch e.Status {
	case http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return e.Status >= 400 && e.Status < 500
}

// IsForbidden reports whether err is a 403 answer.
func IsForbidden(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == http.StatusForbidden
}

// IsPermanent reports whether err is an APIError that retrying cannot fix.
func IsPermanent(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Permanent()
}

// do sends a request. After a network cut an open connection can stay dead
// for minutes while requests wait on it. So a connection that is silent is
// tested, and after a request without an answer the next one gets a new
// connection.
func (c *Client) do(r *http.Request) (*http.Response, error) {
	c.once.Do(func() {
		if c.HTTP != nil {
			return
		}
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.HTTP2 = &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 10 * time.Second}
		c.HTTP = &http.Client{Timeout: 30 * time.Second, Transport: t}
	})
	if c.stale.Swap(false) {
		c.HTTP.CloseIdleConnections()
	}
	resp, err := c.HTTP.Do(r)
	if err != nil {
		c.stale.Store(true)
	}
	return resp, err
}

// Sync sends the cluster's CronJobs.
func (c *Client) Sync(ctx context.Context, req SyncRequest) (SyncResult, error) {
	if req.CronJobs == nil {
		req.CronJobs = []CronJob{}
	}
	body, err := json.Marshal(req)
	if err != nil {
		return SyncResult{}, err
	}
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/api/v1/agent/sync", bytes.NewReader(body))
	if err != nil {
		return SyncResult{}, err
	}
	hr.Header.Set("Authorization", "Bearer "+c.APIKey)
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set("User-Agent", c.UserAgent)
	resp, err := c.do(hr)
	if err != nil {
		return SyncResult{}, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode != http.StatusOK {
		return SyncResult{}, apiError(resp.StatusCode, b)
	}
	var out SyncResult
	if err := json.Unmarshal(b, &out); err != nil {
		return SyncResult{}, fmt.Errorf("downbeat: sync answer: %w", err)
	}
	return out, nil
}

// MaxPings is the most pings Downbeat lists for a check.
const MaxPings = 100

// PingRecord is a ping Downbeat has stored.
type PingRecord struct {
	Kind       string    `json:"kind"`
	RunID      string    `json:"run_id"`
	ReceivedAt time.Time `json:"received_at"`
}

// Pings returns the newest pings of a check, MaxPings at most.
func (c *Client) Pings(ctx context.Context, checkID string) ([]PingRecord, error) {
	hr, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimRight(c.BaseURL, "/")+"/api/v1/checks/"+url.PathEscape(checkID)+"/pings?limit="+strconv.Itoa(MaxPings), nil)
	if err != nil {
		return nil, err
	}
	hr.Header.Set("Authorization", "Bearer "+c.APIKey)
	hr.Header.Set("User-Agent", c.UserAgent)
	resp, err := c.do(hr)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, apiError(resp.StatusCode, b)
	}
	var out struct {
		Pings []PingRecord `json:"pings"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("downbeat: list of pings: %w", err)
	}
	return out.Pings, nil
}

func apiError(status int, b []byte) error {
	var e struct {
		Error string `json:"error"`
	}
	msg := strings.TrimSpace(string(b))
	if json.Unmarshal(b, &e) == nil && e.Error != "" {
		msg = e.Error
	}
	if len(msg) > 300 {
		msg = msg[:300]
	}
	return &APIError{Status: status, Message: msg}
}

// Ping kinds.
const (
	Start   = "start"
	Success = "success"
	Fail    = "fail"
)

// Ping is one report about a run.
type Ping struct {
	URL      string // the check's ping_url
	Kind     string // Start, Success or Fail
	ExitCode *int   // sent instead of Success or Fail when known
	RunID    string // ties the start and finish of one run
	Body     string // optional, e.g. a failure reason and log lines
	// ID names this one ping. Downbeat stores one ping of a kind and an ID for
	// each check within 24 hours, however often it comes.
	ID string
	// At is when it happened, by this machine's clock with its monotonic
	// reading. Each Send says how long ago that was.
	At time.Time
}

// maxAgo is the most Downbeat takes as the age of an event.
const maxAgo = 24 * time.Hour

// age is how long ago t was. The monotonic clock stands still while the machine
// sleeps or its VM is paused, and the wall clock can be set back, so the longer
// of the two counts.
func age(t time.Time) time.Duration {
	return max(time.Since(t), time.Now().Round(0).Sub(t.Round(0)))
}

// PingURL is the address p is sent to now.
func (p Ping) PingURL() string {
	u := p.URL
	switch {
	case p.Kind == Start:
		u += "/start"
	case p.ExitCode != nil:
		u += "/" + strconv.Itoa(*p.ExitCode)
	case p.Kind == Fail:
		u += "/fail"
	}
	q := url.Values{}
	if p.RunID != "" {
		q.Set("rid", p.RunID)
	}
	if p.ID != "" {
		q.Set("pid", p.ID)
	}
	if ago := age(p.At); !p.At.IsZero() && ago >= 0 {
		// Older ones say the most there is: with no age at all on one ping of
		// a run, its run time would be off by a day.
		q.Set("ago", strconv.FormatFloat(min(ago, maxAgo).Seconds(), 'f', 3, 64))
	}
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	return u
}

// Send delivers one ping. Ping URLs carry their own key, so it sends no API
// key, and no error's text holds that key. A 200 means the ping is stored.
func (c *Client) Send(ctx context.Context, p Ping) error {
	if err := c.send(ctx, p); err != nil {
		return keylessError{err, pingKey(p.URL)}
	}
	return nil
}

// keylessError is an error whose text has a ping key taken out: net/http puts
// the address of a failed request into its errors, and a server in between can
// answer with a page that repeats it.
type keylessError struct {
	err error
	key string
}

func (e keylessError) Error() string {
	if e.key == "" {
		return e.err.Error()
	}
	return strings.ReplaceAll(e.err.Error(), e.key, "…")
}

func (e keylessError) Unwrap() error { return e.err }

// pingKey is the secret part of a ping URL: the last part of its path.
func pingKey(u string) string {
	u = strings.TrimRight(u, "/")
	return u[strings.LastIndexByte(u, '/')+1:]
}

func (c *Client) send(ctx context.Context, p Ping) error {
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, p.PingURL(), strings.NewReader(p.Body))
	if err != nil {
		return err
	}
	hr.Header.Set("Content-Type", "text/plain; charset=utf-8")
	hr.Header.Set("User-Agent", c.UserAgent)
	resp, err := c.do(hr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode != http.StatusOK {
		// Before apiError shortens the text: it could leave half a key.
		if key := pingKey(p.URL); key != "" {
			b = bytes.ReplaceAll(b, []byte(key), []byte("…"))
		}
		return apiError(resp.StatusCode, b)
	}
	return nil
}
