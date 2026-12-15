// Command check waits until the agent's reports for e2e/cronjobs.yaml have
// arrived in Downbeat, through the public API, and fails if they are wrong
// or do not arrive in time. It works against Downbeat itself and against
// the fake.
//
//	DOWNBEAT_API_KEY=dbk_... go run ./e2e/check -url http://localhost:8080 -cluster e2e -timeout 4m
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

type check struct {
	ID         string `json:"id"`
	Status     string `json:"status"`
	TimeZone   string `json:"time_zone"`
	Kubernetes *struct {
		Cluster   string `json:"cluster"`
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
	} `json:"kubernetes"`
}

type ping struct {
	Kind       string  `json:"kind"`
	ExitCode   *int    `json:"exit_code"`
	RunID      *string `json:"run_id"`
	DurationMS *int64  `json:"duration_ms"`
}

var (
	base = flag.String("url", "http://localhost:8080", "Downbeat app address")
	clus = flag.String("cluster", "e2e", "cluster name the agent reports")
	wait = flag.Duration("timeout", 4*time.Minute, "how long to wait for runs")
	key  = os.Getenv("DOWNBEAT_API_KEY")
)

func get(path string, v any) error {
	req, _ := http.NewRequest("GET", strings.TrimRight(*base, "/")+path, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("GET %s: %s", path, res.Status)
	}
	return json.NewDecoder(res.Body).Decode(v)
}

// state reads the cluster's checks, by CronJob name, and their pings,
// oldest first.
func state() (map[string]check, map[string][]ping, error) {
	var list struct{ Checks []check }
	if err := get("/api/v1/checks", &list); err != nil {
		return nil, nil, err
	}
	checks, pings := map[string]check{}, map[string][]ping{}
	for _, c := range list.Checks {
		if c.Kubernetes == nil || c.Kubernetes.Cluster != *clus || c.Kubernetes.Namespace != "e2e" {
			continue
		}
		checks[c.Kubernetes.Name] = c
		var ps struct{ Pings []ping }
		if err := get("/api/v1/checks/"+c.ID+"/pings?limit=100", &ps); err != nil {
			return nil, nil, err
		}
		for i := len(ps.Pings) - 1; i >= 0; i-- {
			pings[c.Kubernetes.Name] = append(pings[c.Kubernetes.Name], ps.Pings[i])
		}
	}
	return checks, pings, nil
}

// verdict returns what is still missing or wrong, or "" when all is well.
// done reports whether waiting longer cannot help.
func verdict(checks map[string]check, pings map[string][]ping) (problem string, done bool) {
	if _, ok := checks["ignored-job"]; ok {
		return "ignored-job (downbeat.sh/monitor: false) has a check", true
	}
	for _, n := range []string{"ok-job", "bad-job", "paused-job"} {
		if _, ok := checks[n]; !ok {
			return "no check for " + n + " yet", false
		}
	}
	if s := checks["paused-job"].Status; s != "paused" {
		return "paused-job's check is " + s + ", want paused", true
	}
	if tz := checks["bad-job"].TimeZone; tz != "Asia/Tbilisi" {
		return "bad-job's time zone is " + tz, true
	}
	// Each run is reported once: at most one finish per run id.
	for n, ps := range pings {
		finishes := map[string]int{}
		for _, p := range ps {
			if p.Kind != "start" && p.RunID != nil {
				if finishes[*p.RunID]++; finishes[*p.RunID] > 1 {
					return fmt.Sprintf("%s: run %s reported twice", n, *p.RunID), true
				}
			}
		}
	}
	if !okRun(pings["ok-job"]) {
		for _, p := range pings["ok-job"] {
			if p.Kind == "fail" {
				return "ok-job reported a failure", true
			}
		}
		return "no start and success with exit code 0 for ok-job yet", false
	}
	for _, p := range pings["bad-job"] {
		if p.Kind == "fail" && p.ExitCode != nil && *p.ExitCode == 3 {
			return "", true
		}
	}
	return "no failure with exit code 3 for bad-job yet", false
}

// okRun reports whether a run started and then succeeded with exit code 0.
func okRun(ps []ping) bool {
	started := map[string]bool{}
	for _, p := range ps {
		if p.RunID == nil {
			continue
		}
		if p.Kind == "start" {
			started[*p.RunID] = true
		}
		if p.Kind == "success" && p.ExitCode != nil && *p.ExitCode == 0 && started[*p.RunID] {
			return true
		}
	}
	return false
}

func main() {
	flag.Parse()
	if key == "" {
		fmt.Fprintln(os.Stderr, "check: set DOWNBEAT_API_KEY")
		os.Exit(2)
	}
	deadline := time.Now().Add(*wait)
	last := ""
	for {
		checks, pings, err := state()
		problem, done := "", false
		if err != nil {
			problem = err.Error()
		} else {
			problem, done = verdict(checks, pings)
		}
		if problem != last {
			fmt.Println("check:", or(problem, "all reports arrived"))
			last = problem
		}
		if problem == "" {
			for n, ps := range pings {
				fmt.Printf("  %s: %d pings\n", n, len(ps))
			}
			return
		}
		if done || time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "check: FAILED:", problem)
			os.Exit(1)
		}
		time.Sleep(5 * time.Second)
	}
}

func or(s, def string) string {
	if s == "" {
		return def
	}
	return s
}
