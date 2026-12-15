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
	HTTP      *http.Client
}

// APIError is an answer other than success. Permanent errors (4xx other
// than 408 and 429) are not worth retrying unchanged.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("downbeat: %d: %s", e.Status, e.Message) }

// Permanent reports whether retrying the same request cannot help.
func (e *APIError) Permanent() bool {
	return e.Status >= 400 && e.Status < 500 && e.Status != 408 && e.Status != 429
}

// IsPermanent reports whether err is an APIError that retrying cannot fix.
func IsPermanent(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Permanent()
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 30 * time.Second}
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
	resp, err := c.http().Do(hr)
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
}

// PingURL is the address p is sent to.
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
	if p.RunID != "" {
		u += "?rid=" + url.QueryEscape(p.RunID)
	}
	return u
}

// Send delivers one ping. Ping URLs carry their own key, so it sends no API
// key. A 200 means the ping is stored.
func (c *Client) Send(ctx context.Context, p Ping) error {
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, p.PingURL(), strings.NewReader(p.Body))
	if err != nil {
		return err
	}
	hr.Header.Set("Content-Type", "text/plain; charset=utf-8")
	hr.Header.Set("User-Agent", c.UserAgent)
	resp, err := c.http().Do(hr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode != http.StatusOK {
		return apiError(resp.StatusCode, b)
	}
	return nil
}
