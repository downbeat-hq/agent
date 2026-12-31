package agent

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/downbeat-hq/agent/internal/downbeat"
	"github.com/downbeat-hq/agent/internal/fakedownbeat"
)

// line is the network between the agent and Downbeat.
type line struct {
	down  atomic.Bool  // nothing gets through
	lose  atomic.Int64 // so many answers to pings get lost
	pings atomic.Int64 // that reached Downbeat
}

// onSynctest is a harness without a real network, for synctest's clock.
func onSynctest(t *testing.T, objs ...runtime.Object) (*harness, *line) {
	db, l := fakedownbeat.New("dbk_test"), &line{}
	db.PingBase = "https://x"
	srv := db.Handler()
	return &harness{t: t, kube: fake.NewClientset(objs...), fake: db, ctx: t.Context(), url: db.PingBase, giveUp: time.Hour,
		net: roundTrip(func(r *http.Request) (*http.Response, error) {
			if l.down.Load() {
				return nil, errors.New("no route to host")
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, r)
			if strings.HasPrefix(r.URL.Path, "/ping/") {
				l.pings.Add(1)
				if l.lose.Add(-1) >= 0 {
					return nil, errors.New("connection reset")
				}
			}
			return rec.Result(), nil
		})}, l
}

// about reports whether d is want, or up to a tenth of a second more.
func about(d, want time.Duration) bool { return d >= want && d-want < 100*time.Millisecond }

// A run of 66 seconds during an outage: both pings arrive together after it.
func TestRunTimeAfterAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		h, l := onSynctest(t, cj)
		h.agent(Config{})
		h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
		time.Sleep(10300 * time.Millisecond)
		l.down.Store(true)
		began := time.Now()
		j := h.begin(cj, "x-1", began)
		time.Sleep(66 * time.Second)
		h.end(j, false, time.Now())
		time.Sleep(5 * time.Minute)
		l.down.Store(false)
		time.Sleep(time.Minute)
		ps := h.fake.Pings("ops/x")
		if runs(ps) != "start x-1,success x-1" {
			t.Fatalf("pings: %s", runs(ps))
		}
		if d := ps[1].Received.Sub(ps[0].Received); d > time.Second {
			t.Fatalf("the pings arrived %s apart: no outage", d)
		}
		if at, took := ps[0].Happened.Sub(began), ps[1].Happened.Sub(ps[0].Happened); !about(at, 0) || !about(took, 66*time.Second) {
			t.Errorf("began %s late, took %s", at, took)
		}
	})
}

// Downbeat has the ping, but the agent does not hear so and sends it again.
func TestLostAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		h, l := onSynctest(t, cj)
		h.agent(Config{})
		h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
		l.lose.Store(2)
		j := h.begin(cj, "x-1", time.Now())
		time.Sleep(time.Minute)
		l.lose.Store(2)
		h.end(j, true, time.Now())
		time.Sleep(time.Minute)
		if got := runs(h.fake.Pings("ops/x")); got != "start x-1,fail x-1" || l.pings.Load() != 6 {
			t.Errorf("%d requests, pings: %s", l.pings.Load(), got)
		}
	})
}

// The next agent cannot read what Downbeat has heard and guesses wrong, here
// because the cluster's clock is ahead. The repeat changes nothing.
func TestRepeatAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		h, l := onSynctest(t, cj)
		stop := h.agent(Config{})
		h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
		j := h.begin(cj, "x-1", time.Now().Add(40*time.Second))
		time.Sleep(10 * time.Second)
		h.end(j, false, time.Now().Add(40*time.Second))
		time.Sleep(time.Second)
		stop()
		h.fake.Intercept = func(r *http.Request) int {
			if strings.HasSuffix(r.URL.Path, "/pings") {
				return http.StatusBadGateway
			}
			return 0
		}
		h.agent(Config{})
		time.Sleep(time.Minute)
		if got := runs(h.fake.Pings("ops/x")); got != "start x-1,success x-1" || l.pings.Load() != 3 {
			t.Errorf("%d requests, want 3; pings: %s", l.pings.Load(), got)
		}
	})
}

// A run ends and the next one starts while no agent runs. The next agent takes
// both from the cluster's times.
func TestRunTimeAcrossARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		h, _ := onSynctest(t, cj)
		stop := h.agent(Config{})
		h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
		began := time.Now()
		j := h.begin(cj, "x-1", began)
		time.Sleep(10 * time.Second)
		stop()
		time.Sleep(56 * time.Second)
		h.end(j, false, time.Now())
		time.Sleep(time.Minute)
		next := time.Now()
		h.begin(cj, "x-2", next)
		time.Sleep(time.Minute)
		h.agent(Config{})
		time.Sleep(time.Minute)
		ps := h.fake.Pings("ops/x")
		if runs(ps) != "start x-1,success x-1,start x-2" {
			t.Fatalf("pings: %s", runs(ps))
		}
		// The cluster's times are whole seconds, cut off.
		if took := ps[1].Happened.Sub(ps[0].Happened); took <= 65*time.Second || took > 66*time.Second {
			t.Errorf("took %s", took)
		}
		if at := ps[2].Happened.Sub(next); at <= -time.Second || at > 0 {
			t.Errorf("the next one began %s late", at)
		}
	})
}

// The agent reports nothing before it has gone through all Jobs that are there
// when it starts: one it has not would look new.
func TestGoesThroughAllJobsFirst(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "x", nil)
	h := newHarness(t, cj, jobOf(cj, "x-1"))
	a := New(Config{URL: h.url, APIKey: "dbk_test", Cluster: "test", SyncInterval: time.Hour}, h.kube, slog.New(slog.DiscardHandler))
	a.pendingMu.Lock() // holds up pushJob
	go func() { _ = a.Run(h.ctx) }()
	time.Sleep(700 * time.Millisecond)
	early := h.fake.Syncs()
	a.pendingMu.Unlock()
	if early != 0 {
		t.Error("synced before it had seen the Job")
	}
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 1 })
}

// When a run started and ended, whatever the difference between the cluster's
// clock and the agent's.
func TestWhenARunWas(t *testing.T) {
	const sec = time.Second
	for name, c := range map[string]struct {
		clock          time.Duration // how far the cluster's is ahead
		start, end     time.Duration // since the test began
		sawAt, sawEnd  time.Duration // when the agent hears of them
		found          bool          // the start is from before the agent's
		atStart, atEnd time.Duration // what the pings must say
	}{
		"seen live":                         {0, 300 * time.Millisecond, 900 * time.Millisecond, 300 * time.Millisecond, 900 * time.Millisecond, false, 300 * time.Millisecond, 900 * time.Millisecond},
		"seen live, cluster an hour ahead":  {time.Hour, 5 * sec, 71 * sec, 5 * sec, 71 * sec, false, 5 * sec, 71 * sec},
		"seen live, cluster an hour behind": {-time.Hour, 5 * sec, 71 * sec, 5 * sec, 71 * sec, false, 5 * sec, 71 * sec},
		// The watch was cut when the run ended.
		"end seen late":                         {0, 5 * sec, 71 * sec, 5 * sec, 300 * sec, false, 5 * sec, 71 * sec},
		"end seen late, cluster an hour ahead":  {time.Hour, 5 * sec, 71 * sec, 5 * sec, 300 * sec, false, 5 * sec, 71 * sec},
		"end seen late, cluster an hour behind": {-time.Hour, 5 * sec, 71 * sec, 5 * sec, 300 * sec, false, 5 * sec, 71 * sec},
		// The agent finds the run in progress when it starts.
		"found": {0, 5 * sec, 371 * sec, 305 * sec, 371 * sec, true, 5 * sec, 371 * sec},
		// Both times are off by as much, so that the run time is right.
		"found, cluster 10 s behind": {-10 * sec, 15 * sec, 371 * sec, 305 * sec, 371 * sec, true, 5 * sec, 361 * sec},
		// Never after the ping.
		"found, cluster an hour ahead": {time.Hour, 5 * sec, 371 * sec, 305 * sec, 371 * sec, true, 305 * sec, 371 * sec},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cj := cronJob("ops", "x", nil)
				a, _ := byHand(cj)
				a.lookBack(t.Context(), "ops/x", nil)
				zero := time.Now()
				a.startedAt = zero.Add(-2 * time.Hour) // the end is always from after it
				cluster := func(d time.Duration) time.Time { return zero.Add(d + c.clock).Truncate(time.Second) }
				j := jobOf(cj, "x-1")
				start := metav1.NewTime(cluster(c.start))
				j.Status.StartTime = &start
				time.Sleep(c.sawAt)
				a.pushJob(j, c.found)
				a.reconcilePending(t.Context())
				time.Sleep(c.sawEnd - c.sawAt)
				ended := j.DeepCopy()
				finish(ended, false, cluster(c.end))
				a.pushJob(ended, false)
				time.Sleep(20 * time.Second) // the loop is busy
				a.reconcilePending(t.Context())
				for _, want := range []time.Duration{c.atStart, c.atEnd} {
					p := <-a.send.queue
					if at := p.At.Sub(zero); at != want {
						t.Errorf("%s at %s, want %s", p.Kind, at, want)
					}
				}
			})
		})
	}
}

// A run that ended while no agent ran: only the cluster knows when.
func TestWhenAnEarlierRunEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		a, _ := byHand(cj)
		j := jobOf(cj, "x-1")
		finish(j, true, time.Now().Add(-time.Hour))
		a.pushJob(j, true)
		time.Sleep(30 * time.Second) // until the first sync works
		a.lookBack(t.Context(), "ops/x", []*batchv1.Job{j})
		if p := <-a.send.queue; p.Kind != downbeat.Fail || time.Since(p.At) != time.Hour+30*time.Second {
			t.Errorf("%s, %s ago", p.Kind, time.Since(p.At))
		}
	})
}

// A Job that is suspended and resumed gets a new start time. The run is still
// the one that began first, also when its end is seen late.
func TestWhenAResumedRunEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		a, _ := byHand(cj)
		a.lookBack(t.Context(), "ops/x", nil)
		zero := time.Now()
		j := jobOf(cj, "x-1")
		for _, started := range []bool{true, false, true} { // each a minute
			j = j.DeepCopy()
			if j.Status.StartTime = nil; started {
				now := metav1.Now()
				j.Status.StartTime = &now
			}
			a.pushJob(j, false)
			a.reconcilePending(t.Context())
			time.Sleep(time.Minute)
		}
		j = j.DeepCopy()
		finish(j, false, time.Now())
		time.Sleep(time.Hour)
		a.pushJob(j, false)
		a.reconcilePending(t.Context())
		if n := len(a.send.queue); n != 2 {
			t.Fatalf("%d pings, want 2", n)
		}
		if start, end := <-a.send.queue, <-a.send.queue; !start.At.Equal(zero) || end.At.Sub(zero) != 3*time.Minute {
			t.Errorf("from %s to %s", start.At.Sub(zero), end.At.Sub(zero))
		}
	})
}

// What the agent saw of a Job is forgotten an hour after the Job is gone.
func TestForgetSights(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cj := cronJob("ops", "x", nil)
		a, _ := byHand(cj)
		there, gone := jobOf(cj, "x-1"), jobOf(cj, "x-2")
		a.pushJob(there, false)
		a.pushJob(gone, false)
		a.takeJobs()
		a.held[there.UID], a.asking["ops/x"] = there, true
		for _, want := range []int{2, 1} {
			a.reconcileAll(t.Context())
			if len(a.sights) != want {
				t.Errorf("%d sights, want %d", len(a.sights), want)
			}
			time.Sleep(forgetAfter + time.Second)
		}
	})
}
