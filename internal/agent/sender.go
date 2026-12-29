package agent

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// sender delivers pings in order, one at a time, retrying with backoff:
// Downbeat answers a ping only once it is stored, and 503 means try again.
// Order matters, so a run's finish never overtakes its start.
//
// When the agent stops, the pings still queued are sent for flushFor at most,
// well inside the 30 seconds Kubernetes gives a pod. The next agent reports
// what did not make it, as far as it still can (see restart.go).
type sender struct {
	api   *downbeat.Client
	log   *slog.Logger
	queue chan downbeat.Ping
	// How long one ping is retried before it is given up.
	giveUpAfter time.Duration
	flushFor    time.Duration
	stopping    chan struct{} // closed by stop: send what is queued, then end
	ended       chan struct{} // closed by run
}

const flushFor = 8 * time.Second

func newSender(api *downbeat.Client, log *slog.Logger) *sender {
	return &sender{api: api, log: log, queue: make(chan downbeat.Ping, 10000), giveUpAfter: 30 * time.Minute,
		flushFor: flushFor, stopping: make(chan struct{}), ended: make(chan struct{})}
}

// enqueue adds a ping. When the queue is full (Downbeat unreachable for a
// long time) the ping is dropped and logged rather than blocking the agent.
func (s *sender) enqueue(p downbeat.Ping) {
	select {
	case s.queue <- p:
	default:
		s.log.Error("ping queue full, dropping ping", "url", redact(p.URL), "kind", p.Kind, "run", p.RunID)
	}
}

func (s *sender) run() {
	defer close(s.ended)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-ctx.Done():
		case <-s.stopping:
			time.AfterFunc(s.flushFor, cancel)
		}
	}()
	for ctx.Err() == nil {
		select {
		case p := <-s.queue:
			s.deliver(ctx, p)
		case <-s.stopping:
			select {
			case p := <-s.queue:
				s.deliver(ctx, p)
			default:
				return
			}
		}
	}
}

// stop ends run once the queue is empty, or after flushFor. Nothing may be
// enqueued any more.
func (s *sender) stop() {
	close(s.stopping)
	<-s.ended
	if n := len(s.queue); n > 0 {
		s.log.Warn("stopped with pings not sent", "pings", n)
	}
}

func (s *sender) deliver(ctx context.Context, p downbeat.Ping) {
	deadline := time.Now().Add(s.giveUpAfter)
	wait, stopping := time.Second, s.stopping
	for attempt := 1; ; attempt++ {
		cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := s.api.Send(cctx, p)
		cancel()
		if err == nil {
			s.log.Debug("ping sent", "url", redact(p.URL), "kind", p.Kind, "exit_code", p.ExitCode, "run", p.RunID)
			return
		}
		if ctx.Err() != nil {
			s.log.Warn("stopped before a ping was delivered", "kind", p.Kind, "run", p.RunID, "err", err)
			return
		}
		if downbeat.IsPermanent(err) || time.Now().After(deadline) {
			s.log.Error("ping not delivered", "url", redact(p.URL), "kind", p.Kind, "run", p.RunID, "attempts", attempt, "err", err)
			return
		}
		s.log.Warn("ping failed, retrying", "kind", p.Kind, "run", p.RunID, "in", wait, "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(wait):
			wait = min(wait*2, time.Minute)
		case <-stopping: // no time for a long wait: try now, then start over
			wait, stopping = time.Second, nil
		}
	}
}

// redact keeps a ping URL's secret key out of the logs.
func redact(u string) string {
	i := strings.Index(u, "/ping/")
	if i < 0 {
		return "…"
	}
	key := u[i+len("/ping/"):]
	return u[:i+len("/ping/")] + key[:min(4, len(key))] + "…"
}
