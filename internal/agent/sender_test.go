package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// The tests here run on synctest's clock: minutes pass at once.

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func status(code int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
}

// hang is a request into a network that swallows everything.
func hang(r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func senderFor(rt roundTrip, log *slog.Logger) *sender {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return newSender(&downbeat.Client{HTTP: &http.Client{Transport: rt}}, log)
}

func TestPingsFlowSoonAfterAnOutage(t *testing.T) {
	for outage := time.Second; outage < 10*time.Minute; outage += 7 * time.Second {
		synctest.Test(t, func(t *testing.T) {
			began := time.Now()
			s := senderFor(func(r *http.Request) (*http.Response, error) {
				if time.Since(began) < outage {
					return hang(r)
				}
				return status(200, "ok")
			}, nil)
			s.deliver(t.Context(), downbeat.Ping{URL: "https://x/ping/k"})
			if late := time.Since(began) - outage; late > 30*time.Second {
				t.Errorf("after %s: %s late", outage, late)
			}
		})
	}
}

// With many pings waiting, new ones wait without their log lines.
func TestLongQueueHoldsNoLogs(t *testing.T) {
	s := senderFor(nil, nil)
	for range 1200 {
		s.enqueue(downbeat.Ping{Kind: downbeat.Fail, Body: "Job a/b failed\n" + strings.Repeat("x", 9000)})
	}
	var size int
	var p downbeat.Ping
	for range 1200 {
		p = <-s.queue
		size += len(p.Body)
	}
	if size > 9.1e6 || p.Body != "Job a/b failed" {
		t.Fatalf("%d bytes, the last %q", size, p.Body[:20])
	}
}

// At the end the log tells why the ping was not delivered, not only that the
// agent stopped, and there is no request that cannot succeed.
func TestStopWhileAPingIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		requests := 0
		s := senderFor(func(*http.Request) (*http.Response, error) { requests++; return status(503, "try later") },
			slog.New(slog.NewTextHandler(&buf, nil)))
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		s.deliver(ctx, downbeat.Ping{URL: "https://x/ping/k"})
		if last := buf.String()[strings.Index(buf.String(), "stopped"):]; requests != 1 || !strings.Contains(last, "try later") {
			t.Fatalf("%d requests, log:\n%s", requests, buf.String())
		}
	})
}

// A ping taken from the queue after the stop is not retried at once.
func TestNoHurryAfterTheStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var at []time.Time
		s := senderFor(func(*http.Request) (*http.Response, error) {
			if at = append(at, time.Now()); len(at) == 1 {
				return status(503, "")
			}
			return status(200, "ok")
		}, nil)
		close(s.stopping)
		s.deliver(t.Context(), downbeat.Ping{URL: "https://x/ping/k"})
		if len(at) != 2 || at[1].Sub(at[0]) < time.Second {
			t.Fatalf("requests at %v", at)
		}
	})
}

// asker is an agent of which only ask is used.
func asker(rt roundTrip) *Agent {
	a := New(Config{URL: "https://x"}, fake.NewClientset(), slog.New(slog.DiscardHandler))
	a.api.HTTP = &http.Client{Transport: rt}
	a.startedAt = time.Now()
	return a
}

// askAll asks for n checks and returns how long until all had an answer.
func (a *Agent) askAll(ctx context.Context, n int) time.Duration {
	began := time.Now()
	for i := range n {
		go a.ask(ctx, fmt.Sprintf("ops/%d", i), fmt.Sprint(i), 0, nil)
	}
	for range n {
		<-a.answers
	}
	return time.Since(began)
}

func TestReadingPingsFails(t *testing.T) {
	for name, c := range map[string]struct {
		answer   roundTrip
		checks   int
		within   time.Duration
		requests int64
	}{
		"nothing answers":    {hang, 1000, 45 * time.Second, 16},
		"errors only":        {func(*http.Request) (*http.Response, error) { return nil, errors.New("reset") }, 1000, 10 * time.Second, 16},
		"a deleted check":    {func(*http.Request) (*http.Response, error) { return status(404, "check not found") }, 1, 0, 1},
		"one check, retried": {func(*http.Request) (*http.Response, error) { return status(500, "") }, 1, 5 * time.Second, 3},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var n atomic.Int64
				a := asker(func(r *http.Request) (*http.Response, error) { n.Add(1); return c.answer(r) })
				if d := a.askAll(t.Context(), c.checks); d > c.within || n.Load() > c.requests {
					t.Errorf("%s and %d requests, want %s and %d at most", d, n.Load(), c.within, c.requests)
				}
			})
		})
	}
}

// Once a check's pings could not be read in three tries, the next check gets
// one, until the next sync.
func TestFewerTriesAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests := 0
		a := asker(func(*http.Request) (*http.Response, error) { requests++; return status(500, "") })
		a.askAll(t.Context(), 1)
		if requests != 3 {
			t.Errorf("%d requests for the first check, want 3", requests)
		}
		if a.askAll(t.Context(), 1); requests != 4 {
			t.Errorf("%d requests for both, want 4", requests)
		}
		a.reconcileAll(t.Context())
		if a.askAll(t.Context(), 1); requests != 7 {
			t.Errorf("%d requests with one after a sync, want 7", requests)
		}
	})
}

// Some checks' pings cannot be read, the others' can. The pauses between
// tries hold up nobody else.
func TestReadingSomePingsFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := asker(func(r *http.Request) (*http.Response, error) {
			if len(r.URL.Path) < len("/api/v1/checks/00/pings") { // checks 0 to 9
				return status(500, "")
			}
			time.Sleep(100 * time.Millisecond)
			return status(200, `{"pings":[]}`)
		})
		if d := a.askAll(t.Context(), 100); d > 5*time.Second {
			t.Errorf("took %s", d)
		}
	})
}

func TestStopWhileWaitingToAsk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := asker(hang)
		for range askAtOnce {
			a.askSlot <- struct{}{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		var ended atomic.Bool
		go func() { a.ask(ctx, "ops/x", "x", 0, nil); ended.Store(true) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		if !ended.Load() {
			t.Error("still waits")
			<-a.askSlot // let it go
		}
	})
}
