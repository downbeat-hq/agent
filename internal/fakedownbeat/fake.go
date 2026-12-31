// Package fakedownbeat is a small stand-in for the Downbeat API, for the
// agent's tests and its end-to-end test in a throwaway k3s cluster. It
// implements what the agent calls (cluster sync and pings) and the read
// endpoints the end-to-end check uses (list checks, list a check's pings),
// with the same paths and JSON shapes as Downbeat. It keeps everything in
// memory and does no scheduling or alerting.
package fakedownbeat

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Ping is one ping the fake received.
type Ping struct {
	Kind     string    `json:"kind"`
	ExitCode *int32    `json:"exit_code"`
	RunID    *string   `json:"run_id"`
	Received time.Time `json:"received_at"`
	Body     string    `json:"-"`
	ID       string    `json:"-"` // its pid
	// Happened is Received less the ping's ago, or zero without one.
	Happened time.Time `json:"-"`
}

type check struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Status     string     `json:"status"`
	PingURL    string     `json:"ping_url"`
	Cron       string     `json:"cron"`
	TimeZone   string     `json:"time_zone"`
	LastPingAt *time.Time `json:"last_ping_at"`
	Kubernetes struct {
		ClusterID string `json:"cluster_id"`
		Cluster   string `json:"cluster"`
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
	} `json:"kubernetes"`
	pings []Ping
}

// Server is the fake. Make one with New and serve Handler.
type Server struct {
	// PingBase is put in front of /ping/<key> in ping URLs; set it to the
	// address the agent reaches the fake at.
	PingBase string
	APIKey   string
	// Intercept, when set before the first request, sees every request first.
	// A status other than 0 is the answer to it, as from a proxy in between.
	Intercept func(*http.Request) int

	mu     sync.Mutex
	checks map[string]*check // by namespace/name
	syncs  int
	// interval is what the last sync stated, in seconds, 0 for none.
	interval int64
}

// New returns an empty fake that accepts apiKey.
func New(apiKey string) *Server { return &Server{APIKey: apiKey, checks: map[string]*check{}} }

// SyncInterval is the interval in seconds that the last sync stated, 0 for none.
func (s *Server) SyncInterval() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.interval
}

// Syncs reports how many syncs arrived.
func (s *Server) Syncs() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.syncs
}

// Pings returns the pings for the CronJob namespace/name, oldest first.
func (s *Server) Pings(key string) []Ping {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.checks[key]; c != nil {
		return append([]Ping(nil), c.pings...)
	}
	return nil
}

// Checks returns the namespace/name of every check.
func (s *Server) Checks() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k := range s.checks {
		out = append(out, k)
	}
	return out
}

// Handler serves the fake API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/agent/sync", s.auth(s.handleSync))
	mux.HandleFunc("GET /api/v1/checks", s.auth(s.handleList))
	mux.HandleFunc("GET /api/v1/checks/{id}/pings", s.auth(s.handlePings))
	mux.HandleFunc("POST /ping/{key}", s.handlePing)
	mux.HandleFunc("POST /ping/{key}/{action}", s.handlePing)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Intercept != nil {
			if status := s.Intercept(r); status != 0 {
				// Some proxies repeat the address in their error page.
				http.Error(w, http.StatusText(status)+": "+r.URL.Path, status)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

// AddPing stores a ping of the CronJob namespace/name, as if it had arrived.
func (s *Server) AddPing(key, kind, runID string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[key].add(Ping{Kind: kind, RunID: &runID, Received: at.UTC()})
}

// has reports whether p is the repeat of a stored ping: one of its kind with
// its id, from the last 24 hours.
func (c *check) has(p Ping) bool {
	return p.ID != "" && slices.ContainsFunc(c.pings, func(o Ping) bool {
		return o.ID == p.ID && o.Kind == p.Kind && p.Received.Sub(o.Received) < 24*time.Hour
	})
}

func (c *check) add(p Ping) {
	c.pings = append(c.pings, p)
	c.LastPingAt = &p.Received
	switch p.Kind {
	case "start":
		c.Status = "running"
	case "success":
		c.Status = "up"
	case "fail":
		c.Status = "down"
	}
}

func (s *Server) auth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+s.APIKey {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "missing, unknown or revoked API key"})
			return
		}
		h(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type syncReq struct {
	Cluster    string   `json:"cluster"`
	Interval   *int64   `json:"sync_interval_seconds"` // optional, as in Downbeat
	Namespaces []string `json:"namespaces"`
	CronJobs   []struct {
		Namespace string  `json:"namespace"`
		Name      string  `json:"name"`
		Schedule  string  `json:"schedule"`
		TimeZone  string  `json:"time_zone"`
		Suspended bool    `json:"suspended"`
		CheckName *string `json:"check_name"`
	} `json:"cronjobs"`
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	var in syncReq
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Cluster == "" || in.CronJobs == nil ||
		in.Interval != nil && (*in.Interval < 30 || *in.Interval > 86400) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "bad sync"})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncs++
	s.interval = 0
	if in.Interval != nil {
		s.interval = *in.Interval
	}
	seen := map[string]bool{}
	created, deleted := 0, 0
	var out []*check
	for _, cj := range in.CronJobs {
		key := cj.Namespace + "/" + cj.Name
		seen[key] = true
		c := s.checks[key]
		if c == nil {
			id := strconv.Itoa(len(s.checks)+1) + "-" + strings.ReplaceAll(key, "/", "-")
			c = &check{ID: id, Name: key, Status: "new", PingURL: strings.TrimRight(s.PingBase, "/") + "/ping/key-" + id}
			c.Kubernetes.ClusterID, c.Kubernetes.Cluster = "cl_fake", in.Cluster
			c.Kubernetes.Namespace, c.Kubernetes.Name = cj.Namespace, cj.Name
			s.checks[key] = c
			created++
		}
		if cj.CheckName != nil {
			c.Name = *cj.CheckName
		}
		c.Cron, c.TimeZone = cj.Schedule, cj.TimeZone
		if c.TimeZone == "" {
			c.TimeZone = "UTC"
		}
		if cj.Suspended {
			c.Status = "paused"
		}
		out = append(out, c)
	}
	for key, c := range s.checks {
		inScope := len(in.Namespaces) == 0
		for _, ns := range in.Namespaces {
			inScope = inScope || ns == c.Kubernetes.Namespace
		}
		if inScope && !seen[key] {
			delete(s.checks, key)
			deleted++
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"cluster": map[string]any{"id": "cl_fake", "name": in.Cluster},
		"checks":  out, "skipped": []any{}, "created": created, "updated": 0, "deleted": deleted,
	})
}

func (s *Server) handleList(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []*check{}
	for _, c := range s.checks {
		out = append(out, c)
	}
	writeJSON(w, http.StatusOK, map[string]any{"checks": out})
}

func (s *Server) handlePings(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be a number from 1 to 100"})
			return
		}
		limit = n
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.checks {
		if c.ID == r.PathValue("id") {
			out := make([]Ping, 0, len(c.pings))
			for i := len(c.pings) - 1; i >= 0 && len(out) < limit; i-- { // newest first, as Downbeat
				out = append(out, c.pings[i])
			}
			writeJSON(w, http.StatusOK, map[string]any{"pings": out})
			return
		}
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": "check not found"})
}

func (s *Server) handlePing(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 10<<10))
	s.mu.Lock()
	defer s.mu.Unlock()
	var c *check
	for _, cc := range s.checks {
		if strings.HasSuffix(cc.PingURL, "/ping/"+r.PathValue("key")) {
			c = cc
		}
	}
	if c == nil {
		http.Error(w, "unknown ping key", http.StatusNotFound)
		return
	}
	p := Ping{Kind: "success", Received: time.Now().UTC(), Body: string(body)}
	switch a := r.PathValue("action"); a {
	case "", "success":
	case "start":
		p.Kind = "start"
	case "fail":
		p.Kind = "fail"
	default:
		n, err := strconv.ParseUint(a, 10, 8)
		if err != nil {
			http.Error(w, "unknown ping action", http.StatusNotFound)
			return
		}
		code := int32(n)
		p.ExitCode = &code
		if n != 0 {
			p.Kind = "fail"
		}
	}
	q := r.URL.Query()
	if rid := q.Get("rid"); rid != "" {
		p.RunID = &rid
	}
	// As Downbeat: an ago that is no number from 0 to 86400 is ignored.
	if ago, err := strconv.ParseFloat(q.Get("ago"), 64); err == nil && ago >= 0 && ago <= 86400 {
		p.Happened = p.Received.Add(-time.Duration(ago * float64(time.Second)))
	}
	if p.ID = q.Get("pid"); !c.has(p) {
		c.add(p)
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, "ok\n")
}
