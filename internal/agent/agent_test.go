package agent

import (
	"context"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/downbeat-hq/agent/internal/fakedownbeat"
)

func cronJob(ns, name string, annotations map[string]string) *batchv1.CronJob {
	return &batchv1.CronJob{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("cj-" + name), Annotations: annotations},
		Spec:       batchv1.CronJobSpec{Schedule: "*/5 * * * *"},
	}
}

func jobOf(cj *batchv1.CronJob, name string) *batchv1.Job {
	yes := true
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Namespace: cj.Namespace, Name: name, UID: types.UID("job-" + name),
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "CronJob", Name: cj.Name, UID: cj.UID, Controller: &yes}}},
		Spec: batchv1.JobSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"job-name": name}}},
	}
}

func podOf(j *batchv1.Job, code int32, created time.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: j.Namespace, Name: j.Name + "-pod", Labels: map[string]string{"job-name": j.Name},
			CreationTimestamp: metav1.NewTime(created)},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "main",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code}}}}},
	}
}

func finish(j *batchv1.Job, failed bool, at time.Time) {
	t := metav1.NewTime(at)
	if j.Status.StartTime == nil {
		start := metav1.NewTime(at.Add(-time.Second))
		j.Status.StartTime = &start
	}
	typ := batchv1.JobComplete
	if failed {
		typ = batchv1.JobFailed
	} else {
		j.Status.CompletionTime = &t
	}
	j.Status.Conditions = append(j.Status.Conditions, batchv1.JobCondition{Type: typ, Status: corev1.ConditionTrue,
		LastTransitionTime: t, Reason: "BackoffLimitExceeded", Message: "Job has reached the specified backoff limit"})
}

type harness struct {
	t    *testing.T
	kube *fake.Clientset
	fake *fakedownbeat.Server
	ctx  context.Context
	url  string
	last *Agent // the one started last
	// Set by onSynctest: the way to Downbeat, and how long a ping is retried.
	net    http.RoundTripper
	giveUp time.Duration
}

func start(t *testing.T, cfg Config, objs ...runtime.Object) *harness {
	t.Helper()
	h := newHarness(t, objs...)
	h.agent(cfg)
	h.waitFor("first sync", func() bool { return h.fake.Syncs() > 0 })
	return h
}

// newHarness is a cluster and a Downbeat without an agent yet.
func newHarness(t *testing.T, objs ...runtime.Object) *harness {
	t.Helper()
	db := fakedownbeat.New("dbk_test")
	srv := httptest.NewServer(db.Handler())
	t.Cleanup(srv.Close)
	db.PingBase = srv.URL
	return &harness{t: t, kube: fake.NewClientset(objs...), fake: db, ctx: t.Context(), url: srv.URL}
}

// agent starts an agent and returns how to stop it, as SIGTERM does.
func (h *harness) agent(cfg Config) (stop func()) {
	h.t.Helper()
	cfg.URL, cfg.APIKey, cfg.Cluster, cfg.Version = h.url, "dbk_test", "test", "test"
	if cfg.SyncInterval == 0 {
		cfg.SyncInterval = time.Hour
	}
	if cfg.Logs == "" {
		cfg.Logs = LogsOff
	}
	ctx, cancel := context.WithCancel(context.Background())
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if os.Getenv("AGENT_TEST_LOG") != "" {
		log = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	a := New(cfg, h.kube, log)
	a.send.giveUpAfter, a.send.flushFor, a.settle = 5*time.Second, time.Second, 500*time.Millisecond
	if h.net != nil {
		a.api.HTTP, a.send.giveUpAfter = &http.Client{Transport: h.net}, h.giveUp
	}
	h.last = a
	ended := make(chan struct{})
	go func() { _ = a.Run(ctx); close(ended) }()
	stop = func() { cancel(); <-ended }
	h.t.Cleanup(stop)
	return stop
}

func (h *harness) waitFor(what string, ok func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func kinds(ps []fakedownbeat.Ping) string {
	var out []string
	for _, p := range ps {
		k := p.Kind
		if p.ExitCode != nil {
			k += ":" + string(rune('0'+*p.ExitCode))
		}
		out = append(out, k)
	}
	return strings.Join(out, ",")
}

func TestReportsRuns(t *testing.T) {
	cj := cronJob("ops", "backup", nil)
	skip := cronJob("ops", "ignored", map[string]string{AnnotationMonitor: "false"})
	h := start(t, Config{}, cj, skip)
	if got := h.fake.Checks(); len(got) != 1 || got[0] != "ops/backup" {
		t.Fatalf("checks: %v", got)
	}
	jobs := h.kube.BatchV1().Jobs("ops")
	pods := h.kube.CoreV1().Pods("ops")

	// A run that starts and succeeds.
	j := jobOf(cj, "backup-1")
	now := metav1.Now()
	j.Status.StartTime = &now
	if _, err := jobs.Create(h.ctx, j, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("start ping", func() bool { return len(h.fake.Pings("ops/backup")) == 1 })
	if _, err := pods.Create(h.ctx, podOf(j, 0, time.Now()), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	finish(j, false, time.Now())
	if _, err := jobs.UpdateStatus(h.ctx, j, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("success ping", func() bool { return len(h.fake.Pings("ops/backup")) == 2 })

	// A run that fails with exit code 3, with log capture off.
	j2 := jobOf(cj, "backup-2")
	if _, err := jobs.Create(h.ctx, j2, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pods.Create(h.ctx, podOf(j2, 3, time.Now()), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	finish(j2, true, time.Now())
	if _, err := jobs.UpdateStatus(h.ctx, j2, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("fail ping", func() bool { return len(h.fake.Pings("ops/backup")) == 3 })

	// Deleting finished Jobs reports nothing more.
	_ = jobs.Delete(h.ctx, "backup-1", metav1.DeleteOptions{})
	_ = jobs.Delete(h.ctx, "backup-2", metav1.DeleteOptions{})
	time.Sleep(300 * time.Millisecond)

	ps := h.fake.Pings("ops/backup")
	// backup-2 was first seen finished, so it has no start ping.
	if got := kinds(ps); got != "start,success:0,fail:3" {
		t.Fatalf("pings: %s", got)
	}
	if ps[0].RunID == nil || *ps[0].RunID != "backup-1" || *ps[1].RunID != "backup-1" {
		t.Fatalf("run ids: %v %v", ps[0].RunID, ps[1].RunID)
	}
	if !strings.Contains(ps[2].Body, "BackoffLimitExceeded") || strings.Contains(ps[2].Body, "last lines") {
		t.Fatalf("fail body: %q", ps[2].Body)
	}
}

func TestDeadlineFailureHasNoExitCode(t *testing.T) {
	cj := cronJob("ops", "slow", nil)
	h := start(t, Config{Logs: LogsFailed}, cj)
	j := jobOf(cj, "slow-1")
	if _, err := h.kube.BatchV1().Jobs("ops").Create(h.ctx, j, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// The pod was killed, but its container's exit code was 0.
	if _, err := h.kube.CoreV1().Pods("ops").Create(h.ctx, podOf(j, 0, time.Now()), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	finish(j, true, time.Now())
	if _, err := h.kube.BatchV1().Jobs("ops").UpdateStatus(h.ctx, j, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("fail ping", func() bool { return len(h.fake.Pings("ops/slow")) == 1 })
	ps := h.fake.Pings("ops/slow")
	if got := kinds(ps); got != "fail" {
		t.Fatalf("pings: %s", got)
	}
	// Log capture on for failures: the fake clientset's log is "fake logs".
	if !strings.Contains(ps[0].Body, "fake logs") {
		t.Fatalf("no logs in %q", ps[0].Body)
	}
}

func TestBackfillReportsOnlyTheLatestEarlierRun(t *testing.T) {
	cj := cronJob("ops", "nightly", nil)
	old, last, running := jobOf(cj, "nightly-1"), jobOf(cj, "nightly-2"), jobOf(cj, "nightly-3")
	finish(old, false, time.Now().Add(-2*time.Hour))
	finish(last, true, time.Now().Add(-time.Hour))
	now := metav1.NewTime(time.Now().Add(-time.Minute))
	running.Status.StartTime = &now
	h := start(t, Config{}, cj, old, last, running, podOf(last, 1, time.Now().Add(-time.Hour)))
	h.waitFor("backfill", func() bool { return len(h.fake.Pings("ops/nightly")) == 2 })
	time.Sleep(200 * time.Millisecond)
	if got := kinds(h.fake.Pings("ops/nightly")); got != "fail:1,start" {
		t.Fatalf("pings: %s", got)
	}
}

func TestOptInAndNamespaces(t *testing.T) {
	in := cronJob("a", "in", map[string]string{AnnotationMonitor: "true"})
	out := cronJob("a", "out", nil)
	other := cronJob("b", "other", map[string]string{AnnotationMonitor: "true"})
	h := start(t, Config{OptIn: true, Namespaces: []string{"a"}}, in, out, other)
	if got := h.fake.Checks(); len(got) != 1 || got[0] != "a/in" {
		t.Fatalf("checks: %v", got)
	}
}

func TestToDownbeat(t *testing.T) {
	tz, yes, ads := "Asia/Tbilisi", true, int64(900)
	cj := cronJob("ops", "x", map[string]string{AnnotationName: " Nightly ", AnnotationGrace: "10m", AnnotationMaxRuntime: "bad"})
	cj.Spec.TimeZone, cj.Spec.Suspend = &tz, &yes
	cj.Spec.JobTemplate.Spec.ActiveDeadlineSeconds = &ads
	d, warns := toDownbeat(cj)
	if d.TimeZone != tz || !d.Suspended || *d.CheckName != "Nightly" || *d.GraceSeconds != 600 || d.MaxRuntimeSeconds != nil || len(warns) != 1 {
		t.Fatalf("%+v %v", d, warns)
	}
	delete(cj.Annotations, AnnotationMaxRuntime)
	if d, _ := toDownbeat(cj); d.MaxRuntimeSeconds == nil || *d.MaxRuntimeSeconds != 900 {
		t.Fatalf("activeDeadlineSeconds: %+v", d)
	}
}

func TestConfigFromEnv(t *testing.T) {
	env := map[string]string{"DOWNBEAT_API_KEY": "dbk_x", "DOWNBEAT_CLUSTER": "prod", "DOWNBEAT_NAMESPACES": "a, b,",
		"DOWNBEAT_CHANNEL_IDS": "3,4", "DOWNBEAT_LOGS": "failed", "DOWNBEAT_SYNC_INTERVAL": "2m"}
	c, err := ConfigFromEnv(func(k string) string { return env[k] })
	if err != nil || len(c.Namespaces) != 2 || c.ChannelIDs[1] != 4 || c.SyncInterval != 2*time.Minute || c.URL != "https://app.downbeat.sh" {
		t.Fatalf("%+v %v", c, err)
	}
	if _, err := ConfigFromEnv(func(string) string { return "" }); err == nil {
		t.Fatal("empty config accepted")
	}
	env["DOWNBEAT_LOGS"] = "everything"
	if _, err := ConfigFromEnv(func(k string) string { return env[k] }); err == nil {
		t.Fatal("bad DOWNBEAT_LOGS accepted")
	}
}

// Every sync says how often the agent syncs.
func TestSyncStatesItsInterval(t *testing.T) {
	for _, c := range []struct {
		interval time.Duration
		want     int64
	}{
		{30 * time.Second, 30},
		{5 * time.Minute, 300},
		{90*time.Second + time.Millisecond, 91},
		{24*time.Hour - time.Millisecond, 86400},
		{24 * time.Hour, 86400},
		{24*time.Hour + time.Millisecond, 86400},
		{math.MaxInt64, 86400},
	} {
		h := start(t, Config{SyncInterval: c.interval}, cronJob("ops", "nightly", nil))
		if got := h.fake.SyncInterval(); got != c.want {
			t.Errorf("%v: sent %d, want %d", c.interval, got, c.want)
		}
	}
}

// More Jobs than the old 4,096-entry event channel held. client-go queues
// handler calls without limit, so a blocked handler never stopped the cache
// sync; the agent now keeps one pending entry per Job instead, and starts
// and reports as before.
func TestManyJobsDoNotBlockStartup(t *testing.T) {
	cj := cronJob("ops", "busy", nil)
	objs := []runtime.Object{cj}
	old := time.Now().Add(-48 * time.Hour)
	for i := range 5000 {
		j := jobOf(cj, "busy-"+strconv.Itoa(i))
		finish(j, false, old)
		objs = append(objs, j)
	}
	h := start(t, Config{}, objs...)
	if got := h.fake.Checks(); len(got) != 1 || got[0] != "ops/busy" {
		t.Fatalf("checks: %v", got)
	}
	// And it still reports a new run afterwards.
	j := jobOf(cj, "busy-new")
	now := metav1.Now()
	j.Status.StartTime = &now
	if _, err := h.kube.BatchV1().Jobs("ops").Create(h.ctx, j, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.waitFor("start ping", func() bool {
		for _, p := range h.fake.Pings("ops/busy") {
			if p.Kind == "start" && p.RunID != nil && *p.RunID == "busy-new" {
				return true
			}
		}
		return false
	})
}
