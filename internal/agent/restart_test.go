package agent

import (
	"bytes"
	"context"
	"io"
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
	"k8s.io/apimachinery/pkg/types"
	k8stesting "k8s.io/client-go/testing"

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

// byHand is an agent whose run loop is the test. Its cluster is empty: every
// Job it hears of is deleted already.
func byHand(cj *batchv1.CronJob) (a *Agent, queued func() string) {
	a = asker(nil)
	a.checks["ops/"+cj.Name] = downbeat.Check{ID: "1", PingURL: "https://x/ping/k"}
	return a, func() string {
		var out []string
		for len(a.send.queue) > 0 {
			p := <-a.send.queue
			out = append(out, p.Kind+" "+p.RunID)
		}
		return strings.Join(out, ",")
	}
}

// A held run ends and its Job is deleted, and the answer comes before the
// run loop has looked at that.
func TestAnswerBeforeTheLatestChange(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		ends map[string]bool
		want string
	}{
		"its end is known":     {map[string]bool{"x-1": true}, "start x-2"},
		"its end is not known": {nil, "success x-1,start x-2"},
	} {
		t.Run(name, func(t *testing.T) {
			cj := cronJob("ops", "x", nil)
			a, queued := byHand(cj)
			running := func(name string, at time.Time) *batchv1.Job {
				j, start := jobOf(cj, name), metav1.NewTime(at)
				j.Status.StartTime = &start
				return j
			}
			first := running("x-1", a.startedAt.Add(-time.Minute))
			a.asking["ops/x"] = true
			a.reconcile(t.Context(), first)
			a.reconcile(t.Context(), running("x-2", a.startedAt.Add(20*time.Second)))
			ended := first.DeepCopy()
			finish(ended, false, a.startedAt.Add(10*time.Second))
			a.pushJob(ended, false)
			a.answered(t.Context(), answer{key: "ops/x", checkID: "1", settled: true,
				heard: &heard{starts: map[string]bool{"x-1": true}, ends: c.ends}})
			a.reconcilePending(t.Context())
			if got := queued(); got != c.want {
				t.Errorf("pings: %s, want %s", got, c.want)
			}
		})
	}
}

// The delete event of an old Job comes after the agent looked back, which did
// not find the Job any more. A run the agent saw running is another matter.
func TestLateDeleteEvent(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "x", nil)
	a, queued := byHand(cj)
	a.lookBack(t.Context(), "ops/x", nil)
	old := jobOf(cj, "x-1")
	finish(old, true, a.startedAt.Add(-time.Hour))
	for range 2 {
		a.reconcile(t.Context(), old)
	}
	if got := queued(); got != "" {
		t.Errorf("pings: %s, want none", got)
	}

	seen, start := jobOf(cj, "x-2"), metav1.NewTime(a.startedAt.Add(-time.Minute))
	seen.Status.StartTime = &start
	a.reconcile(t.Context(), seen)
	ended := seen.DeepCopy()
	finish(ended, true, a.startedAt.Add(-time.Second)) // the cluster's clock is behind
	a.reconcile(t.Context(), ended)
	if got := queued(); got != "start x-2,fail x-2" {
		t.Errorf("pings: %s", got)
	}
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
	asked := h.countQuestions()
	h.agent(Config{})
	h.waitFor("the question", func() bool { return asked.Load() > 0 })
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
	asked := h.countQuestions()
	h.agent(Config{})
	h.waitFor("the first question", func() bool { return asked.Load() == 1 })
	time.Sleep(100 * time.Millisecond)
	h.fake.AddPing("ops/both", "success", "both-1", time.Now())
	h.fake.AddPing("ops/both", "start", "both-2", time.Now())
	h.waitFor("the second question", func() bool { return asked.Load() == 2 })
	h.expect("ops/both", "start both-1,success both-1,start both-2")
}

// An unheard run from well before the agent's start is reported at once: no
// stopping agent is about to send it.
func TestNoSecondQuestionForAnOlderRun(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "older", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/older", "success", "older-0", now.Add(-time.Hour))
	h.end(h.begin(cj, "older-1", now.Add(-10*time.Minute)), false, now.Add(-9*time.Minute))
	h.begin(cj, "older-2", now.Add(-time.Minute))
	asked := h.countQuestions()
	h.agent(Config{})
	h.expect("ops/older", "success older-0,success older-1,start older-2")
	if n := asked.Load(); n != 1 {
		t.Fatalf("%d questions, want 1", n)
	}
}

// countQuestions counts the requests for a check's pings.
func (h *harness) countQuestions() *atomic.Int64 {
	var n atomic.Int64
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/pings") {
			n.Add(1)
		}
		return 0
	}
	return &n
}

// A run that starts, ends and is deleted while the agent waits for the first
// of two answers.
func TestRunDuringTheQuestion(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "gone", nil)
	h := synced(t, cj)
	now := time.Now()
	h.fake.AddPing("ops/gone", "success", "gone-0", now.Add(-time.Hour))
	h.end(h.begin(cj, "gone-1", now.Add(-time.Minute)), false, now.Add(-10*time.Second))
	var asked atomic.Int64
	answer := make(chan struct{})
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/pings") && asked.Add(1) == 1 {
			<-answer
		}
		return 0
	}
	h.agent(Config{})
	h.waitFor("the first question", func() bool { return asked.Load() == 1 })
	j := h.begin(cj, "gone-2", time.Now())
	time.Sleep(50 * time.Millisecond)
	h.end(j, false, time.Now().Add(time.Second))
	time.Sleep(50 * time.Millisecond)
	h.delete("gone-2")
	close(answer)
	h.waitFor("the second question", func() bool { return asked.Load() == 2 })
	h.expect("ops/gone", "success gone-0,success gone-1,success gone-2")
}

func (h *harness) delete(job string) {
	h.t.Helper()
	if err := h.kube.BatchV1().Jobs("ops").Delete(h.ctx, job, metav1.DeleteOptions{}); err != nil {
		h.t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // for the agent to see it
}

// Jobs are cleaned up while the agent starts. An old failure, reported long
// ago, must not come again; a run that Downbeat has not heard of must come.
func TestJobDeletedWhileTheAgentStarts(t *testing.T) {
	t.Parallel()
	cj, unheard := cronJob("ops", "tidy", nil), cronJob("ops", "unheard", nil)
	h := synced(t, cj, unheard)
	now := time.Now()
	h.fake.AddPing("ops/unheard", "success", "unheard-1", now.Add(-time.Hour))
	h.end(h.begin(unheard, "unheard-2", now.Add(-6*time.Minute)), false, now.Add(-5*time.Minute))
	h.end(h.begin(cj, "tidy-1", now.Add(-3*time.Hour)), true, now.Add(-2*time.Hour))
	h.fake.AddPing("ops/tidy", "fail", "tidy-1", now.Add(-2*time.Hour))
	h.fake.AddPing("ops/tidy", "success", "by hand", now.Add(-time.Hour))
	syncing, goOn := make(chan struct{}), make(chan struct{})
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasSuffix(r.URL.Path, "/sync") {
			close(syncing)
			<-goOn
		}
		return 0
	}
	h.agent(Config{})
	<-syncing
	time.Sleep(100 * time.Millisecond)
	h.delete("tidy-1")
	h.delete("unheard-2")
	close(goOn)
	h.waitFor("sync", func() bool { return h.fake.Syncs() == 2 })
	h.expect("ops/tidy", "fail tidy-1,success by hand")
	h.expect("ops/unheard", "success unheard-1,success unheard-2")
}

// A Job that is in the cluster and held as well counts once, as it is now.
func TestJobsIn(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "x", nil)
	h := newHarness(t, cj, jobOf(cj, "x-1"))
	stop := h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	stop() // its state is the test's now
	h.last.held = map[types.UID]*batchv1.Job{}
	for _, name := range []string{"x-1", "x-2"} {
		j := jobOf(cj, name)
		j.Labels = map[string]string{"held": "yes"}
		h.last.held[j.UID] = j
	}
	for ns, want := range map[string]string{"": "x-1:,x-2:yes", "ops": "x-1:,x-2:yes", "other": ""} {
		var got []string
		for _, j := range h.last.jobsIn(ns) {
			got = append(got, j.Name+":"+j.Labels["held"])
		}
		if s := strings.Join(got, ","); s != want {
			t.Errorf("%q: %s, want %s", ns, s, want)
		}
	}
}

// Two runs end in the second in which the agent starts. That is not before
// its start, though the cluster's time for it is.
func TestRunsEndInTheSecondOfTheStart(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "same", nil)
	h := synced(t, cj)
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(1200 * time.Millisecond)))
	now := time.Now()
	h.fake.AddPing("ops/same", "success", "same-0", now.Add(-time.Hour))
	h.end(h.begin(cj, "same-1", now.Add(-4*time.Minute)), true, now)
	h.end(h.begin(cj, "same-2", now.Add(-2*time.Minute)), false, now)
	h.agent(Config{})
	h.expect("ops/same", "success same-0,fail same-1,success same-2")
}

// The agent is told to stop while it reads the log of a run: the next agent
// sends the whole of it.
func TestStopWhileReadingTheLog(t *testing.T) {
	t.Parallel()
	cj := cronJob("ops", "log", nil)
	h := newHarness(t, cj)
	stop := h.agent(Config{Logs: LogsAll})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	j := h.begin(cj, "log-1", time.Now().Add(-time.Minute))
	if _, err := h.kube.CoreV1().Pods("ops").Create(h.ctx, podOf(j, 0, time.Now()), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.expect("ops/log", "start log-1")
	var once sync.Once
	stopped := make(chan struct{})
	h.kube.PrependReactor("get", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "log" {
			once.Do(func() {
				go func() { stop(); close(stopped) }()
				time.Sleep(100 * time.Millisecond)
			})
		}
		return false, nil, nil
	})
	h.end(j, false, time.Now())
	<-stopped
	if got := runs(h.fake.Pings("ops/log")); got != "start log-1" {
		t.Fatalf("pings: %s", got)
	}
	time.Sleep(time.Second)
	h.agent(Config{Logs: LogsAll})
	h.expect("ops/log", "start log-1,success log-1")
	if body := h.fake.Pings("ops/log")[1].Body; !strings.Contains(body, "fake logs") {
		t.Fatalf("text: %s", body)
	}
}

// A firewall refuses every ping with a certain log line. The ping goes
// without it, and does not hold back the others.
func TestForbiddenText(t *testing.T) {
	t.Parallel()
	bad, good := cronJob("ops", "bad", nil), cronJob("ops", "good", nil)
	h := newHarness(t, bad, good)
	h.fake.Intercept = func(r *http.Request) int {
		if strings.HasPrefix(r.URL.Path, "/ping/") {
			b, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(b))
			if bytes.Contains(b, []byte("fake logs")) {
				return http.StatusForbidden
			}
		}
		return 0
	}
	h.agent(Config{Logs: LogsAll})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	j := h.begin(bad, "bad-1", time.Now())
	if _, err := h.kube.CoreV1().Pods("ops").Create(h.ctx, podOf(j, 3, time.Now()), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.expect("ops/bad", "start bad-1")
	h.end(j, true, time.Now().Add(time.Second))
	time.Sleep(50 * time.Millisecond)
	h.begin(good, "good-1", time.Now())
	h.waitFor("the next ping", func() bool { return len(h.fake.Pings("ops/good")) == 1 })
	h.expect("ops/bad", "start bad-1,fail bad-1")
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
		{"its start ping came after its end", "running", 2900 * time.Millisecond, 0, true, false},
		{"another run started 3 s after it", "running", 3 * time.Second, 0, true, true},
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
	var refused atomic.Int64
	h.fake.Intercept = func(r *http.Request) int {
		if down.Load() && strings.HasPrefix(r.URL.Path, "/ping/") {
			refused.Add(1)
			return http.StatusServiceUnavailable
		}
		return 0
	}
	// The start waits for its first retry, the end behind it.
	waiting := func() bool { return refused.Swap(0) > 0 && len(h.last.send.queue) == 1 }
	stop := h.agent(Config{})
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	h.expect0("ops/last")
	down.Store(true)
	j := h.begin(cj, "last-1", time.Now().Add(-time.Minute))
	h.waitFor("the start", func() bool { return refused.Load() == 1 })
	h.end(j, true, time.Now())
	h.waitFor("both pings", waiting)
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
	h.waitFor("the start", func() bool { return refused.Load() > 0 })
	h.end(j, false, time.Now())
	h.waitFor("both pings", waiting)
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
	ok := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(ok.Close)
	newSender(&downbeat.Client{}, log).deliver(context.Background(), downbeat.Ping{URL: ok.URL + "/ping/" + key})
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
	got := buf.String()
	if strings.Count(got, "\n") < 10 || !strings.Contains(got, "ping sent") {
		t.Errorf("not the expected lines")
	}
	for i := range len(key) - 3 { // no piece of it either
		if strings.Contains(got, key[i:i+4]) {
			t.Errorf("the log holds %s", key[i:i+4])
		}
	}
	if t.Failed() {
		t.Logf("log:\n%s", got)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func newServer(t *testing.T, db *fakedownbeat.Server) string {
	srv := httptest.NewServer(db.Handler())
	t.Cleanup(srv.Close)
	return srv.URL
}
