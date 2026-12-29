package agent

import (
	"bytes"
	"context"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/downbeat-hq/agent/internal/downbeat"
	"github.com/downbeat-hq/agent/internal/fakedownbeat"
)

// runs is like kinds, with each ping's run: "start a,success a".
func runs(ps []fakedownbeat.Ping) string {
	var out []string
	for _, p := range ps {
		out = append(out, p.Kind+" "+*p.RunID)
	}
	return strings.Join(out, ",")
}

// begin and end put a Job into the cluster and finish it there. The
// cluster's times are whole seconds.
func (h *harness) begin(cj *batchv1.CronJob, name string, at time.Time) *batchv1.Job {
	h.t.Helper()
	j := jobOf(cj, name)
	t := metav1.NewTime(at.Truncate(time.Second))
	j.Status.StartTime = &t
	if _, err := h.kube.BatchV1().Jobs(j.Namespace).Create(h.ctx, j, metav1.CreateOptions{}); err != nil {
		h.t.Fatal(err)
	}
	return j
}

func (h *harness) end(j *batchv1.Job, failed bool, at time.Time) {
	h.t.Helper()
	finish(j, failed, at.Truncate(time.Second))
	if _, err := h.kube.BatchV1().Jobs(j.Namespace).UpdateStatus(h.ctx, j, metav1.UpdateOptions{}); err != nil {
		h.t.Fatal(err)
	}
}

// expect waits for the pings of a CronJob and that no more follow.
func (h *harness) expect(key, want string) {
	h.t.Helper()
	h.waitFor(want, func() bool { return len(h.fake.Pings(key)) >= strings.Count(want, ",")+1 })
	time.Sleep(700 * time.Millisecond) // longer than settle
	if got := runs(h.fake.Pings(key)); got != want {
		h.t.Fatalf("%s:\n got %s\nwant %s", key, got, want)
	}
}

// synced is a harness whose fake has checks for the CronJobs already, as an
// earlier agent left them.
func synced(t *testing.T, objs ...runtime.Object) *harness {
	h := newHarness(t, objs...)
	stop := h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	stop()
	return h
}

// The agent restarts during a run of some seconds, and the run ends
// meanwhile: seconds after its own start ping.
func TestRestartAroundAShortRun(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "short", nil)
	h := newHarness(t, cj)
	stop := h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	j := h.begin(cj, "short-1", time.Now())
	h.expect("ops/short", "start short-1")
	stop()
	h.end(j, false, time.Now().Add(-time.Second))
	stop = h.agent(Config{})
	h.expect("ops/short", "start short-1,success short-1")
	// One more restart: both are known now.
	stop()
	h.agent(Config{})
	h.expect("ops/short", "start short-1,success short-1")
}

// A run ends and the next one starts while the agent is not running. The end
// of the older one goes first: after the start it would end the newer one.
func TestRestartReportsTheEndBeforeTheNextStart(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "busy", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/busy", "start", "busy-1", now.Add(-5*time.Minute))
	h.end(h.begin(cj, "busy-1", now.Add(-5*time.Minute)), true, now.Add(-2*time.Minute))
	h.begin(cj, "busy-2", now.Add(-time.Minute))
	h.agent(Config{})
	h.expect("ops/busy", "start busy-1,fail busy-1,start busy-2")
}

// The same for runs that overlap, where the newer one started before the
// older one ended. Older finished runs are not reported.
func TestRestartWithOverlappingRuns(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "allow", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/allow", "start", "allow-0", now.Add(-20*time.Minute))
	h.end(h.begin(cj, "allow-0", now.Add(-20*time.Minute)), false, now.Add(-10*time.Minute))
	h.end(h.begin(cj, "allow-1", now.Add(-9*time.Minute)), false, now.Add(-2*time.Minute))
	h.begin(cj, "allow-3", now.Add(-2*time.Minute))
	h.begin(cj, "allow-2", now.Add(-4*time.Minute))
	h.agent(Config{})
	h.expect("ops/allow", "start allow-0,success allow-1,start allow-2,start allow-3")
}

func TestRestartRepeatsNothing(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "known", nil)
	h := synced(t, cj)
	now := time.Now()
	for i, n := range []string{"known-1", "known-2"} {
		at := now.Add(time.Duration(i-10) * time.Minute)
		h.fake.AddPing("ops/known", "start", n, at)
		h.fake.AddPing("ops/known", "success", n, at.Add(20*time.Second))
		// The end by the cluster's clock, a minute ahead of Downbeat's.
		h.end(h.begin(cj, n, at.Add(time.Minute)), false, at.Add(80*time.Second))
	}
	h.fake.AddPing("ops/known", "start", "known-3", now.Add(-time.Minute))
	h.fake.AddPing("ops/known", "success", "by hand", now.Add(-30*time.Second))
	h.begin(cj, "known-3", now.Add(-time.Minute))
	want := runs(h.fake.Pings("ops/known"))
	h.agent(Config{})
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 2 })
	h.expect("ops/known", want)
}

// A list of 100 pings that all came after a run's end says nothing about it:
// then the agent leaves it.
func TestRestartWithAFullList(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "full", nil)
	h := synced(t, cj)
	now := time.Now()
	h.end(h.begin(cj, "full-1", now.Add(-3*time.Hour)), false, now.Add(-2*time.Hour))
	for i := range downbeat.MaxPings {
		h.fake.AddPing("ops/full", "success", "other", now.Add(-time.Hour+time.Duration(i)*time.Second))
	}
	h.agent(Config{})
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 2 })
	time.Sleep(700 * time.Millisecond)
	if n := len(h.fake.Pings("ops/full")); n != downbeat.MaxPings {
		t.Fatalf("%d pings, want no new one", n)
	}
}

// The agent before this one still sends its last pings when the new one
// first asks.
func TestRestartBesideAnAgentThatStops(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "both", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/both", "start", "both-1", now.Add(-time.Minute))
	h.end(h.begin(cj, "both-1", now.Add(-time.Minute)), false, now.Add(-2*time.Second))
	h.begin(cj, "both-2", now.Add(-time.Second))
	asked := make(chan struct{}, 10)
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/pings") {
			defer func() { asked <- struct{}{} }()
		}
		return 0
	}
	h.agent(Config{})
	<-asked
	time.Sleep(100 * time.Millisecond)
	h.fake.AddPing("ops/both", "success", "both-1", time.Now())
	h.fake.AddPing("ops/both", "start", "both-2", time.Now())
	h.expect("ops/both", "start both-1,success both-1,start both-2")
}

// A run that starts, ends and is deleted while the agent waits for the answer.
func TestRunDuringTheQuestion(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "gone", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/gone", "success", "gone-0", now.Add(-time.Hour))
	h.end(h.begin(cj, "gone-1", now.Add(-time.Minute)), false, now.Add(-30*time.Second))
	h.agent(Config{})
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 2 })
	time.Sleep(100 * time.Millisecond)
	j := h.begin(cj, "gone-2", time.Now())
	time.Sleep(50 * time.Millisecond)
	h.end(j, false, time.Now().Add(time.Second))
	time.Sleep(50 * time.Millisecond)
	_ = h.kube.BatchV1().Jobs("ops").Delete(h.ctx, "gone-2", metav1.DeleteOptions{})
	h.expect("ops/gone", "success gone-0,success gone-1,success gone-2")
}

// When the pings cannot be read, the check's last ping has to do.
func TestRestartWithoutTheList(t *testing.T) {
	t.Parallel()
	short, told := cronJob("ops", "short", nil), cronJob("ops", "told", nil)
	h := synced(t, short, told)
	now := time.Now()
	h.fake.AddPing("ops/short", "start", "short-1", now.Add(-20*time.Second))
	h.end(h.begin(short, "short-1", now.Add(-20*time.Second)), false, now.Add(-10*time.Second))
	h.fake.AddPing("ops/told", "success", "told-1", now.Add(-20*time.Second))
	h.end(h.begin(told, "told-1", now.Add(-40*time.Second)), false, now.Add(-20*time.Second))
	h.fake.AddPing("ops/told", "start", "told-2", now.Add(-10*time.Second))
	h.begin(told, "told-2", now.Add(-10*time.Second))
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/pings") {
			return http.StatusBadGateway
		}
		return 0
	}
	h.agent(Config{})
	h.expect("ops/short", "start short-1,success short-1")
	h.expect("ops/told", "success told-1,start told-2")
}

func TestTimeRule(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name, status string
		last         time.Duration // the check's last ping, from at
		job          time.Duration // the Job's end or start, from at
		start, end   bool          // heard?
	}{
		{"start 0.4 s ago, ended 14 s later", "running", 400 * time.Millisecond, 14 * time.Second, false, false},
		{"ended in the second of its start ping", "running", 400 * time.Millisecond, 0, true, false},
		{"another run started after it", "running", time.Minute, 0, true, true},
		{"ended just before the ping of its end", "up", 800 * time.Millisecond, 0, false, true},
		{"the cluster's clock is ahead", "up", 0, 10 * time.Second, false, true},
		{"ended long after the last ping", "up", 0, time.Hour, false, false},
	} {
		last, when := at.Add(c.last), metav1.NewTime(at.Add(c.job))
		start, end := timeRule(downbeat.Check{Status: c.status, LastPingAt: &last})
		j := &batchv1.Job{Status: batchv1.JobStatus{StartTime: &when}}
		if start(j) != c.start || end(j, when.Time) != c.end {
			t.Errorf("%s: start heard %t, end heard %t", c.name, start(j), end(j, when.Time))
		}
	}
}

// Jobs seen in the same pass come out of a map: the order must not depend on it.
func TestOrderWithinOnePass(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "x", nil)
	at := time.Now().Truncate(time.Second)
	a, b, c, d := jobOf(cj, "a"), jobOf(cj, "b"), jobOf(cj, "c"), jobOf(cj, "d")
	finish(a, false, at) // a and b end in the same second
	finish(b, true, at)
	began := metav1.NewTime(at.Add(-time.Minute))
	b.Status.StartTime = &began
	earlier := metav1.NewTime(at.Add(-2 * time.Minute))
	a.Status.StartTime = &earlier
	for i, j := range []*batchv1.Job{c, d} {
		t := metav1.NewTime(at.Add(time.Duration(i-1) * time.Second)) // c overlaps a
		j.Status.StartTime = &t
	}
	for range 20 {
		jobs := []*batchv1.Job{a, b, c, d}
		rand.Shuffle(len(jobs), func(i, k int) { jobs[i], jobs[k] = jobs[k], jobs[i] })
		var got string
		for _, j := range inOrder(jobs) {
			got += j.Name
		}
		if got != "abcd" {
			t.Fatalf("order %s", got)
		}
	}
}

// Reading pings costs one request for each CronJob with a Job in question,
// not for each CronJob, and only a few at once.
func TestAsksLittle(t *testing.T) {
	t.Parallel()
	var objs []runtime.Object
	var active []*batchv1.CronJob
	for i := range 300 {
		cj := cronJob("ops", "quiet-"+strconv.Itoa(i), nil)
		objs = append(objs, cj)
		if i%2 == 0 { // its last run is too long ago to be reported
			j := jobOf(cj, cj.Name+"-1")
			finish(j, false, time.Now().Add(-25*time.Hour))
			objs = append(objs, j)
		}
	}
	for i := range 40 {
		cj := cronJob("ops", "active-"+strconv.Itoa(i), nil)
		active = append(active, cj)
		objs = append(objs, cj)
	}
	h := synced(t, objs...)
	for i := range 300 {
		h.fake.AddPing("ops/quiet-"+strconv.Itoa(i), "success", "earlier", time.Now().Add(-25*time.Hour))
	}
	for _, cj := range active {
		at := time.Now().Add(-time.Minute)
		h.fake.AddPing("ops/"+cj.Name, "start", cj.Name+"-1", at)
		h.begin(cj, cj.Name+"-1", at)
	}
	var asked, now, most atomic.Int64
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/pings") {
			asked.Add(1)
			n := now.Add(1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			time.Sleep(5 * time.Millisecond)
			now.Add(-1)
		}
		return 0
	}
	h.agent(Config{})
	h.waitFor("all questions", func() bool { return asked.Load() >= 40 })
	time.Sleep(700 * time.Millisecond)
	if asked.Load() != 40 || most.Load() > 4 {
		t.Fatalf("%d requests, %d at once; want 40, at most 4 at once", asked.Load(), most.Load())
	}
}

// The pod is told to stop while pings wait: they are still sent.
func TestStopSendsWhatIsQueued(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "last", nil)
	h := newHarness(t, cj)
	var down atomic.Bool
	h.fake.Intercept = func(r *http.Request) int {
		if down.Load() && strings.HasPrefix(r.URL.Path, "/ping/") {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	stop := h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	h.expect0("ops/last")
	down.Store(true)
	j := h.begin(cj, "last-1", time.Now().Add(-time.Minute))
	time.Sleep(200 * time.Millisecond)
	h.end(j, true, time.Now())
	time.Sleep(200 * time.Millisecond)
	down.Store(false)
	stop() // before the first retry is due
	if got := runs(h.fake.Pings("ops/last")); got != "start last-1,fail last-1" {
		t.Fatalf("pings: %s", got)
	}

	// With Downbeat away it does not hold up the pod, and the next agent
	// reports the run.
	stop = h.agent(Config{})
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 2 })
	time.Sleep(100 * time.Millisecond)
	down.Store(true)
	j = h.begin(cj, "last-2", time.Now())
	time.Sleep(100 * time.Millisecond)
	h.end(j, false, time.Now())
	time.Sleep(100 * time.Millisecond)
	began := time.Now()
	stop()
	if d := time.Since(began); d > 3*time.Second {
		t.Fatalf("stopping took %s", d)
	}
	down.Store(false)
	time.Sleep(time.Second) // the cluster's times are whole seconds
	h.agent(Config{})
	h.expect("ops/last", "start last-1,fail last-1,success last-2")
}

func (h *harness) expect0(key string) {
	h.t.Helper()
	if n := len(h.fake.Pings(key)); n != 0 {
		h.t.Fatalf("%d pings for %s, want none", n, key)
	}
}

// Something between the agent and Downbeat refuses requests for a while.
func TestForbiddenIsRetried(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "wall", nil)
	h := newHarness(t, cj)
	var pings, syncs atomic.Int64
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasPrefix(r.URL.Path, "/ping/") && pings.Add(1) <= 2 ||
			strings.HasSuffix(r.URL.Path, "/sync") && syncs.Add(1) == 2 {
			return http.StatusForbidden
		}
		return 0
	}
	h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	h.begin(cj, "wall-1", time.Now())
	h.expect("ops/wall", "start wall-1")
	// The sync for a new CronJob is refused once and comes again long
	// before the next regular one.
	if _, err := h.kube.BatchV1().CronJobs("ops").Create(h.ctx, cronJob("ops", "new", nil), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("the new check", func() bool { return len(h.fake.Checks()) == 2 })
}

// No log line holds a ping key, whatever goes wrong.
func TestLogHoldsNoPingKey(t *testing.T) {
	t.Parallel()
	const key = "Yc4uQ0n2vS8eR5wK1mZtAQ"
	var mu sync.Mutex
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(writerFunc(func(b []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(b)
	}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	db := fakedownbeat.New("k")
	for _, status := range []int{0, 403, 404, 503} {
		db.Intercept = func(*http.Request) int { return status }
		srv := newServer(t, db)
		s := newSender(&downbeat.Client{}, log)
		s.giveUpAfter = 0
		s.deliver(context.Background(), downbeat.Ping{URL: srv + "/ping/" + key, Kind: downbeat.Start, RunID: "r"})
	}
	s := newSender(&downbeat.Client{}, log)
	s.queue = make(chan downbeat.Ping) // full
	s.enqueue(downbeat.Ping{URL: "https://127.0.0.1:1/ping/" + key})
	for _, u := range []string{"http://127.0.0.1:1/ping/" + key, "http://127.0.0.1:1/" + key, "nothing://x/ping/" + key} {
		s.giveUpAfter = 0
		s.deliver(context.Background(), downbeat.Ping{URL: u, Kind: downbeat.Fail, RunID: "r"})
		// And while it retries, and when it is stopped.
		s.giveUpAfter = time.Hour
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		s.deliver(ctx, downbeat.Ping{URL: u, Kind: downbeat.Fail, RunID: "r"})
		cancel()
	}
	if got := buf.String(); strings.Contains(got, key) || strings.Count(got, "\n") < 10 {
		t.Fatalf("log:\n%s", got)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func newServer(t *testing.T, db *fakedownbeat.Server) string {
	srv := httptest.NewServer(db.Handler())
	t.Cleanup(srv.Close)
	return srv.URL
}
