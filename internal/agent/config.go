package agent

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Log capture modes.
const (
	LogsOff    = "off"
	LogsFailed = "failed"
	LogsAll    = "all"
)

// Config is the agent's settings, read from the environment (the Helm
// chart sets them from its values).
type Config struct {
	URL          string        // DOWNBEAT_URL: the Downbeat app, default https://app.downbeat.sh
	APIKey       string        // DOWNBEAT_API_KEY: an editor key
	Cluster      string        // DOWNBEAT_CLUSTER: this cluster's name in Downbeat
	Namespaces   []string      // DOWNBEAT_NAMESPACES: comma-separated; empty means all
	OptIn        bool          // DOWNBEAT_OPT_IN: watch only CronJobs annotated downbeat.sh/monitor: "true"
	AlertEmails  []string      // DOWNBEAT_ALERT_EMAILS: who new checks alert
	ChannelIDs   []int64       // DOWNBEAT_CHANNEL_IDS
	Logs         string        // DOWNBEAT_LOGS: off (default), failed or all
	LogLines     int64         // DOWNBEAT_LOG_LINES: last lines sent, default 50
	SyncInterval time.Duration // DOWNBEAT_SYNC_INTERVAL: default 5m
	HealthAddr   string        // DOWNBEAT_HEALTH_ADDR: default :8081; empty turns it off
	Version      string
}

// ConfigFromEnv reads the configuration and checks it.
func ConfigFromEnv(getenv func(string) string) (Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	c := Config{
		URL:          strings.TrimRight(or(getenv("DOWNBEAT_URL"), "https://app.downbeat.sh"), "/"),
		APIKey:       strings.TrimSpace(getenv("DOWNBEAT_API_KEY")),
		Cluster:      strings.TrimSpace(getenv("DOWNBEAT_CLUSTER")),
		Namespaces:   list(getenv("DOWNBEAT_NAMESPACES")),
		AlertEmails:  list(getenv("DOWNBEAT_ALERT_EMAILS")),
		Logs:         or(strings.ToLower(strings.TrimSpace(getenv("DOWNBEAT_LOGS"))), LogsOff),
		LogLines:     50,
		SyncInterval: 5 * time.Minute,
		HealthAddr:   or(getenv("DOWNBEAT_HEALTH_ADDR"), ":8081"),
	}
	if getenv("DOWNBEAT_HEALTH_ADDR") == "off" {
		c.HealthAddr = ""
	}
	var errs []error
	if c.APIKey == "" {
		errs = append(errs, errors.New("DOWNBEAT_API_KEY is not set"))
	}
	if c.Cluster == "" {
		errs = append(errs, errors.New("DOWNBEAT_CLUSTER is not set"))
	}
	if v := getenv("DOWNBEAT_OPT_IN"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("DOWNBEAT_OPT_IN: %v", err))
		}
		c.OptIn = b
	}
	for _, s := range list(getenv("DOWNBEAT_CHANNEL_IDS")) {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			errs = append(errs, fmt.Errorf("DOWNBEAT_CHANNEL_IDS: %q is not a number", s))
		}
		c.ChannelIDs = append(c.ChannelIDs, id)
	}
	switch c.Logs {
	case LogsOff, LogsFailed, LogsAll:
	default:
		errs = append(errs, fmt.Errorf("DOWNBEAT_LOGS must be off, failed or all, not %q", c.Logs))
	}
	if v := getenv("DOWNBEAT_LOG_LINES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 1 || n > 1000 {
			errs = append(errs, errors.New("DOWNBEAT_LOG_LINES must be 1 to 1000"))
		}
		c.LogLines = n
	}
	if v := getenv("DOWNBEAT_SYNC_INTERVAL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 30*time.Second {
			errs = append(errs, errors.New("DOWNBEAT_SYNC_INTERVAL must be a duration of at least 30s"))
		}
		c.SyncInterval = d
	}
	return c, errors.Join(errs...)
}

// intervalSeconds is the sync interval as Downbeat takes it: whole seconds,
// rounded up, and a day for anything longer.
func intervalSeconds(d time.Duration) int64 {
	return int64((min(d, 24*time.Hour) + time.Second - 1) / time.Second)
}

func or(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return strings.TrimSpace(s)
}

func list(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
