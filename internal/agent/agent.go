// Package agent watches a cluster's CronJobs and Jobs and reports them to
// Downbeat: it keeps one check per CronJob (by syncing the CronJob list)
// and pings each check as Jobs start and finish.
//
// It only reads from the cluster: CronJobs and Jobs (list, watch), Pods
// (list, for exit codes) and, only when log capture is on, Pod logs.
package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// Backfill rules for runs that finished while the agent was not running.
const (
	// Only the latest finished run of each CronJob is reported, and only if
	// it finished this long after the check's last ping (so a restart does
	// not report a run twice) ...
	backfillMargin = 30 * time.Second
	// ... and no longer ago than this.
	backfillWindow = 24 * time.Hour
	// syncDebounce gathers a burst of CronJob changes into one sync.
	syncDebounce = 3 * time.Second
)

// Agent is one running agent.
type Agent struct {
	cfg  Config
	kube kubernetes.Interface
	api  *downbeat.Client
	log  *slog.Logger
	now  func() time.Time

	factories []informers.SharedInformerFactory
	cronjobs  []batchlisters.CronJobLister
	jobs      []batchlisters.JobLister

	// Informer callbacks never block: they note what changed and nudge
	// the run loop, which picks the changes up when it is free. A burst
	// of updates to one Job is one reconcile of its latest state.
	cronJobsDirty chan struct{} // 1-buffered
	jobsDirty     chan struct{} // 1-buffered
	pendingMu     sync.Mutex
	pendingJobs   map[types.UID]*batchv1.Job

	send *sender

	// Owned by the run loop.
	startedAt  time.Time
	checks     map[string]downbeat.Check // by CronJob namespace/name
	backfilled map[string]bool           // CronJobs whose earlier runs were looked at
	runs       map[types.UID]*run
	cjHash     string // what the last sync sent, to tell whether to send again early

	ready      atomic.Bool
	lastSyncOK atomic.Int64 // unix seconds
}

// run is what the agent has told Downbeat about one Job.
type run struct {
	started, finished bool
	// When the Job was last seen in the cluster. A run is forgotten an hour
	// after its Job is gone: a delete event can still be queued when the
	// Job has left the cache, and must not report the run again.
	seen time.Time
}

// forgetAfter is how long a run is remembered after its Job is gone.
const forgetAfter = time.Hour

// New makes an agent. Call Run to start it.
func New(cfg Config, kube kubernetes.Interface, log *slog.Logger) *Agent {
	api := &downbeat.Client{BaseURL: cfg.URL, APIKey: cfg.APIKey, UserAgent: "downbeat-agent/" + cfg.Version}
	a := &Agent{
		cfg: cfg, kube: kube, api: api, log: log, now: time.Now,
		cronJobsDirty: make(chan struct{}, 1),
		jobsDirty:     make(chan struct{}, 1),
		pendingJobs:   map[types.UID]*batchv1.Job{},
		send:          newSender(api, log),
		checks:        map[string]downbeat.Check{},
		backfilled:    map[string]bool{},
		runs:          map[types.UID]*run{},
	}
	namespaces := cfg.Namespaces
	if len(namespaces) == 0 {
		namespaces = []string{metav1.NamespaceAll}
	}
	for _, ns := range namespaces {
		f := informers.NewSharedInformerFactoryWithOptions(kube, 10*time.Minute, informers.WithNamespace(ns))
		cji := f.Batch().V1().CronJobs()
		ji := f.Batch().V1().Jobs()
		_, _ = cji.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(any) { nudge(a.cronJobsDirty) },
			UpdateFunc: func(any, any) { nudge(a.cronJobsDirty) },
			DeleteFunc: func(any) { nudge(a.cronJobsDirty) },
		})
		_, _ = ji.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(o any) { a.pushJob(o) },
			UpdateFunc: func(_, o any) { a.pushJob(o) },
			DeleteFunc: func(o any) { a.pushJob(o) },
		})
		a.factories = append(a.factories, f)
		a.cronjobs = append(a.cronjobs, cji.Lister())
		a.jobs = append(a.jobs, ji.Lister())
	}
	return a
}

// nudge wakes the run loop without ever blocking.
func nudge(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// pushJob notes a Job's latest state (a deleted Job's last one) for the run
// loop. A change and a delete are reconciled the same way.
func (a *Agent) pushJob(o any) {
	if d, ok := o.(cache.DeletedFinalStateUnknown); ok {
		o = d.Obj
	}
	j, ok := o.(*batchv1.Job)
	if !ok {
		return
	}
	if _, owned := ownerCronJob(j); !owned {
		return
	}
	a.pendingMu.Lock()
	a.pendingJobs[j.UID] = j
	a.pendingMu.Unlock()
	nudge(a.jobsDirty)
}

// takeJobs hands over the Jobs noted since the last call.
func (a *Agent) takeJobs() []*batchv1.Job {
	a.pendingMu.Lock()
	defer a.pendingMu.Unlock()
	out := make([]*batchv1.Job, 0, len(a.pendingJobs))
	for _, j := range a.pendingJobs {
		out = append(out, j)
	}
	clear(a.pendingJobs)
	return out
}

// Run watches the cluster until ctx ends.
func (a *Agent) Run(ctx context.Context) error {
	a.startedAt = a.now()
	if a.cfg.HealthAddr != "" {
		go a.serveHealth(ctx)
	}
	go a.send.run(ctx)
	for _, f := range a.factories {
		f.Start(ctx.Done())
	}
	for _, f := range a.factories {
		for typ, ok := range f.WaitForCacheSync(ctx.Done()) {
			if !ok {
				return fmt.Errorf("cache for %v did not sync", typ)
			}
		}
	}
	a.log.Info("watching", "cluster", a.cfg.Cluster, "namespaces", a.namespacesLabel(), "downbeat", a.cfg.URL,
		"opt_in", a.cfg.OptIn, "logs", a.cfg.Logs)

	// The first sync, retried until it works: without it the agent does not
	// know where to ping.
	for wait := 2 * time.Second; ; wait = min(wait*2, time.Minute) {
		err := a.sync(ctx)
		if err == nil {
			break
		}
		a.log.Error("sync failed", "err", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
	a.ready.Store(true)
	a.reconcileAll(ctx)

	ticker := time.NewTicker(a.cfg.SyncInterval)
	defer ticker.Stop()
	var debounce <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			a.syncAndReconcile(ctx)
		case <-debounce:
			debounce = nil
			if a.cronJobsHash() != a.cjHash {
				a.syncAndReconcile(ctx)
			}
		case <-a.cronJobsDirty:
			if debounce == nil {
				debounce = time.After(syncDebounce)
			}
		case <-a.jobsDirty:
			for _, j := range a.takeJobs() {
				a.reconcile(ctx, j)
			}
		}
	}
}

func (a *Agent) syncAndReconcile(ctx context.Context) {
	if err := a.sync(ctx); err != nil {
		a.log.Error("sync failed", "err", err)
		return
	}
	a.reconcileAll(ctx)
}

func (a *Agent) namespacesLabel() string {
	if len(a.cfg.Namespaces) == 0 {
		return "all"
	}
	return strings.Join(a.cfg.Namespaces, ",")
}

// watchedCronJobs lists the CronJobs the agent reports on, sorted.
func (a *Agent) watchedCronJobs() []*batchv1.CronJob {
	var out []*batchv1.CronJob
	for _, l := range a.cronjobs {
		list, _ := l.List(labels.Everything())
		for _, cj := range list {
			if watched(cj, a.cfg.OptIn) {
				out = append(out, cj)
			}
		}
	}
	slices.SortFunc(out, func(x, y *batchv1.CronJob) int {
		return strings.Compare(x.Namespace+"/"+x.Name, y.Namespace+"/"+y.Name)
	})
	return out
}

// cronJobsHash is a fingerprint of what a sync would send now.
func (a *Agent) cronJobsHash() string {
	var b strings.Builder
	for _, cj := range a.watchedCronJobs() {
		d, _ := toDownbeat(cj)
		fmt.Fprintf(&b, "%s|%s|%s|%s|%t|%v|%v|%v\n", d.Namespace, d.Name, d.Schedule, d.TimeZone, d.Suspended,
			deref(d.CheckName), deref(d.GraceSeconds), deref(d.MaxRuntimeSeconds))
	}
	return b.String()
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// sync sends the watched CronJobs to Downbeat and keeps the checks it
// answers with.
func (a *Agent) sync(ctx context.Context) error {
	req := downbeat.SyncRequest{
		Cluster:      a.cfg.Cluster,
		AgentVersion: a.cfg.Version,
		Namespaces:   a.cfg.Namespaces,
		CronJobs:     []downbeat.CronJob{},
		AlertEmails:  a.cfg.AlertEmails,
		ChannelIDs:   a.cfg.ChannelIDs,
	}
	for _, cj := range a.watchedCronJobs() {
		d, warns := toDownbeat(cj)
		for _, w := range warns {
			a.log.Warn("ignoring annotation", "cronjob", cj.Namespace+"/"+cj.Name, "problem", w)
		}
		req.CronJobs = append(req.CronJobs, d)
	}
	hash := a.cronJobsHash()
	cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	res, err := a.api.Sync(cctx, req)
	if err != nil {
		return err
	}
	a.cjHash = hash
	a.lastSyncOK.Store(a.now().Unix())
	checks := make(map[string]downbeat.Check, len(res.Checks))
	for _, c := range res.Checks {
		if c.Kubernetes != nil {
			checks[c.Kubernetes.Namespace+"/"+c.Kubernetes.Name] = c
		}
	}
	a.checks = checks
	for k := range a.backfilled {
		if _, ok := checks[k]; !ok {
			delete(a.backfilled, k) // a check made again later is looked at again
		}
	}
	for _, s := range res.Skipped {
		a.log.Warn("CronJob has no check", "cronjob", s.Namespace+"/"+s.Name, "reason", s.Reason)
	}
	lvl := slog.LevelDebug
	if res.Created+res.Updated+res.Deleted > 0 {
		lvl = slog.LevelInfo
	}
	a.log.Log(ctx, lvl, "synced", "cronjobs", len(req.CronJobs), "checks", len(res.Checks),
		"created", res.Created, "updated", res.Updated, "deleted", res.Deleted, "skipped", len(res.Skipped))
	return nil
}

func (a *Agent) allJobs() []*batchv1.Job {
	var out []*batchv1.Job
	for _, l := range a.jobs {
		list, _ := l.List(labels.Everything())
		out = append(out, list...)
	}
	return out
}

// reconcileAll looks at every Job: after a sync, checks may be new.
func (a *Agent) reconcileAll(ctx context.Context) {
	jobs := a.allJobs()
	byCronJob := map[string][]*batchv1.Job{}
	for _, j := range jobs {
		if cj, ok := ownerCronJob(j); ok {
			byCronJob[j.Namespace+"/"+cj] = append(byCronJob[j.Namespace+"/"+cj], j)
		}
	}
	for key, chk := range a.checks {
		if !a.backfilled[key] {
			a.backfill(ctx, chk, byCronJob[key])
			a.backfilled[key] = true
		}
	}
	for _, j := range jobs {
		a.reconcile(ctx, j)
	}
	now := a.now()
	for uid, r := range a.runs {
		if now.Sub(r.seen) > forgetAfter {
			delete(a.runs, uid)
		}
	}
}

// backfill handles a CronJob's Jobs the first time its check is known:
// runs that ended before the agent started are not reported, except the
// latest one when Downbeat has not heard of it yet, and a run in progress
// is reported as started unless its check already is running.
func (a *Agent) backfill(ctx context.Context, chk downbeat.Check, jobs []*batchv1.Job) {
	var latest *batchv1.Job
	var latestAt time.Time
	for _, j := range jobs {
		s := stateOf(j)
		r := a.runOf(j)
		switch {
		case s.Done && s.FinishedAt.Before(a.startedAt):
			r.started, r.finished = true, true
			if s.FinishedAt.After(latestAt) {
				latest, latestAt = j, s.FinishedAt
			}
		case !s.Done && s.Started && j.Status.StartTime.Time.Before(a.startedAt):
			r.started = true
			if chk.Status != "running" {
				a.report(ctx, chk, j, downbeat.Start, s)
			}
		}
	}
	if latest == nil || a.now().Sub(latestAt) > backfillWindow {
		return
	}
	if chk.LastPingAt != nil && !latestAt.After(chk.LastPingAt.Add(backfillMargin)) {
		return
	}
	a.log.Info("reporting a run that ended while the agent was not running", "job", latest.Namespace+"/"+latest.Name)
	a.finish(ctx, chk, latest, stateOf(latest))
}

func (a *Agent) runOf(j *batchv1.Job) *run {
	r := a.runs[j.UID]
	if r == nil {
		r = &run{}
		a.runs[j.UID] = r
	}
	r.seen = a.now()
	return r
}

// reconcile reports what is new about one Job.
func (a *Agent) reconcile(ctx context.Context, j *batchv1.Job) {
	cjName, ok := ownerCronJob(j)
	if !ok {
		return
	}
	key := j.Namespace + "/" + cjName
	chk, ok := a.checks[key]
	if !ok || !a.backfilled[key] {
		return // not watched, no check (yet), or skipped; looked at again after the next sync
	}
	s := stateOf(j)
	r := a.runOf(j)
	if s.Started && !r.started && !s.Done {
		r.started = true
		a.report(ctx, chk, j, downbeat.Start, s)
	}
	if s.Done && !r.finished {
		r.started, r.finished = true, true
		a.finish(ctx, chk, j, s)
	}
}

// finish reports the end of a run, with its exit code when a pod has one,
// and the failure reason and (when log capture is on) the last log lines.
func (a *Agent) finish(ctx context.Context, chk downbeat.Check, j *batchv1.Job, s runState) {
	kind := downbeat.Success
	if s.Failed {
		kind = downbeat.Fail
	}
	a.report(ctx, chk, j, kind, s)
}

func (a *Agent) report(ctx context.Context, chk downbeat.Check, j *batchv1.Job, kind string, s runState) {
	p := downbeat.Ping{URL: chk.PingURL, Kind: kind, RunID: j.Name}
	if kind != downbeat.Start {
		pods, err := a.podsOf(ctx, j)
		if err != nil {
			a.log.Warn("cannot list the Job's pods; reporting without an exit code", "job", j.Namespace+"/"+j.Name, "err", err)
		}
		code, haveCode := exitCode(pods)
		// A Job that failed with exit code 0 (stopped by its deadline, say)
		// is still a failure: then send no code.
		if haveCode && (code != 0) == s.Failed {
			p.ExitCode = &code
		} else {
			haveCode = false
		}
		var body strings.Builder
		body.WriteString(failureLine(j, s, code, haveCode))
		body.WriteString("\n")
		if a.cfg.Logs == LogsAll || (a.cfg.Logs == LogsFailed && s.Failed) {
			if pod := newestPod(pods); pod != nil {
				body.WriteString(a.tail(ctx, pod))
			}
		}
		p.Body = body.String()
	}
	a.log.Info("run", "job", j.Namespace+"/"+j.Name, "check", chk.Name, "kind", kind, "exit_code", deref(p.ExitCode))
	a.send.enqueue(p)
}

func (a *Agent) podsOf(ctx context.Context, j *batchv1.Job) ([]corev1.Pod, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var sel string
	if j.Spec.Selector != nil {
		ls, err := metav1.LabelSelectorAsSelector(j.Spec.Selector)
		if err == nil {
			sel = ls.String()
		}
	}
	if sel == "" {
		sel = "job-name=" + j.Name
	}
	list, err := a.kube.CoreV1().Pods(j.Namespace).List(cctx, metav1.ListOptions{LabelSelector: sel})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

// tail returns the last lines of the pod's containers' logs, at most 8 KB.
func (a *Agent) tail(ctx context.Context, pod *corev1.Pod) string {
	var b strings.Builder
	for _, c := range pod.Spec.Containers {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		lines, limit := a.cfg.LogLines, int64(8<<10)
		rc, err := a.kube.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
			Container: c.Name, TailLines: &lines, LimitBytes: &limit,
		}).Stream(cctx)
		if err != nil {
			cancel()
			fmt.Fprintf(&b, "\n(no logs from %s/%s: %v)\n", pod.Name, c.Name, err)
			continue
		}
		data, _ := io.ReadAll(io.LimitReader(rc, limit))
		rc.Close()
		cancel()
		fmt.Fprintf(&b, "\n--- last lines of %s/%s ---\n%s", pod.Name, c.Name, data)
		if b.Len() > 9<<10 {
			break
		}
	}
	return b.String()
}

func (a *Agent) serveHealth(ctx context.Context) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !a.ready.Load() {
			http.Error(w, "waiting for the first sync with Downbeat", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintf(w, "ok, last sync %s\n", time.Unix(a.lastSyncOK.Load(), 0).UTC().Format(time.RFC3339))
	})
	srv := &http.Server{Addr: a.cfg.HealthAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		a.log.Error("health server", "err", err)
	}
}
