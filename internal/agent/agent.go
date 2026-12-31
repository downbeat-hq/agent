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

const (
	// backfillWindow is how long ago a run that ended while the agent was
	// not running may have ended and still be reported.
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
	// jobsSeen say when pushJob has had every Job of the first listing.
	jobsSeen []cache.InformerSynced

	// Informer callbacks never block: they note what changed and nudge
	// the run loop, which picks the changes up when it is free. A burst
	// of updates to one Job is one reconcile of its latest state.
	cronJobsDirty chan struct{} // 1-buffered
	jobsDirty     chan struct{} // 1-buffered
	pendingMu     sync.Mutex
	pendingJobs   map[types.UID]*batchv1.Job
	sights        map[types.UID]sight // guarded by pendingMu too, see sight.go

	send *sender

	// Owned by the run loop.
	startedAt  time.Time
	settledAt  time.Time                 // see settleAfter
	checks     map[string]downbeat.Check // by CronJob namespace/name
	backfilled map[string]bool           // CronJobs whose earlier runs were looked at
	asking     map[string]bool           // CronJobs whose check's pings are being read, see restart.go
	held       map[types.UID]*batchv1.Job
	runs       map[types.UID]*run
	cjHash     string // what the last sync sent, to tell whether to send again early

	answers  chan answer   // from ask to the run loop
	askSlot  chan struct{} // one element for each request in progress
	askOnce  atomic.Bool   // reading failed for one check after all tries: one try each until the next sync
	askFails atomic.Int32  // failed reads in a row
	settle   time.Duration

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
	// If this agent reported the start: when that was, by the agent's clock and
	// by the cluster's.
	startAt, clusterStart time.Time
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
		sights:        map[types.UID]sight{},
		send:          newSender(api, log),
		checks:        map[string]downbeat.Check{},
		backfilled:    map[string]bool{},
		asking:        map[string]bool{},
		held:          map[types.UID]*batchv1.Job{},
		runs:          map[types.UID]*run{},
		answers:       make(chan answer),
		askSlot:       make(chan struct{}, askAtOnce),
		settle:        settleAfter,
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
		reg, err := ji.Informer().AddEventHandler(cache.ResourceEventHandlerDetailedFuncs{
			AddFunc:    func(o any, first bool) { a.pushJob(o, first) },
			UpdateFunc: func(_, o any) { a.pushJob(o, false) },
			DeleteFunc: func(o any) { a.pushJob(o, false) },
		})
		if err == nil { // it fails only for an informer that is stopped
			a.jobsSeen = append(a.jobsSeen, reg.HasSynced)
		}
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
// loop. A change and a delete are reconciled the same way. found is for a Job of
// the first listing.
func (a *Agent) pushJob(o any, found bool) {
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
	a.saw(j, found)
	a.pendingMu.Unlock()
	nudge(a.jobsDirty)
}

// takeJobs hands over the Jobs noted since the last call, in reporting order.
func (a *Agent) takeJobs() []*batchv1.Job {
	a.pendingMu.Lock()
	defer a.pendingMu.Unlock()
	out := make([]*batchv1.Job, 0, len(a.pendingJobs))
	for _, j := range a.pendingJobs {
		out = append(out, j)
	}
	clear(a.pendingJobs)
	return inOrder(out)
}

// reconcilePending looks at the Jobs noted since the last call.
func (a *Agent) reconcilePending(ctx context.Context) {
	for _, j := range a.takeJobs() {
		a.reconcile(ctx, j)
	}
}

// Run watches the cluster until ctx ends. Then it takes no more Jobs and
// sends the pings that still wait, for a few seconds at most.
func (a *Agent) Run(ctx context.Context) error {
	now := a.now()
	a.startedAt = now.Truncate(time.Second) // as the cluster's times are
	a.settledAt = now.Add(a.settle)
	if a.cfg.HealthAddr != "" {
		go a.serveHealth(ctx)
	}
	go a.send.run()
	defer a.send.stop()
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
	if !cache.WaitForCacheSync(ctx.Done(), a.jobsSeen...) {
		return errors.New("the first Jobs did not arrive")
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
	var debounce, retry <-chan time.Time
	var wait time.Duration
	syncNow := func() {
		if a.syncAndReconcile(ctx) {
			retry, wait = nil, 0
			return
		}
		wait = min(max(2*wait, 2*time.Second), time.Minute)
		retry = time.After(wait)
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			syncNow()
		case <-retry:
			syncNow()
		case <-debounce:
			debounce = nil
			if a.cronJobsHash() != a.cjHash {
				syncNow()
			}
		case an := <-a.answers:
			a.answered(ctx, an)
		case <-a.cronJobsDirty:
			if debounce == nil {
				debounce = time.After(syncDebounce)
			}
		case <-a.jobsDirty:
			a.reconcilePending(ctx)
		}
	}
}

// syncAndReconcile reports whether the sync worked.
func (a *Agent) syncAndReconcile(ctx context.Context) bool {
	if err := a.sync(ctx); err != nil {
		a.log.Error("sync failed", "err", err)
		return false
	}
	a.reconcileAll(ctx)
	return true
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
		SyncInterval: intervalSeconds(a.cfg.SyncInterval),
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

// jobsIn lists the Jobs of a namespace, or of all ("") that are watched:
// those in the cluster and those held that are deleted already.
func (a *Agent) jobsIn(ns string) []*batchv1.Job {
	var out []*batchv1.Job
	seen := map[types.UID]bool{}
	for _, l := range a.jobs {
		list, _ := l.Jobs(ns).List(labels.Everything())
		for _, j := range list {
			seen[j.UID] = true
			out = append(out, j)
		}
	}
	for uid, j := range a.held {
		if !seen[uid] && (ns == metav1.NamespaceAll || j.Namespace == ns) {
			out = append(out, j)
		}
	}
	return out
}

// reconcileAll looks at every Job: after a sync, checks may be new.
func (a *Agent) reconcileAll(ctx context.Context) {
	a.askFails.Store(0)
	a.askOnce.Store(false)
	// A Job noted before now can be deleted again. It has to be looked at
	// together with the others, or its run would not be reported.
	for _, j := range a.takeJobs() {
		a.held[j.UID] = j
	}
	jobs := a.jobsIn(metav1.NamespaceAll)
	byCronJob := map[string][]*batchv1.Job{}
	for _, j := range jobs {
		if cj, ok := ownerCronJob(j); ok {
			byCronJob[j.Namespace+"/"+cj] = append(byCronJob[j.Namespace+"/"+cj], j)
		}
	}
	for key := range a.checks {
		if !a.backfilled[key] && !a.asking[key] {
			a.lookBack(ctx, key, byCronJob[key])
		}
	}
	for _, j := range inOrder(jobs) {
		a.reconcile(ctx, j)
	}
	for uid, j := range a.held {
		if cj, _ := ownerCronJob(j); !a.asking[j.Namespace+"/"+cj] {
			delete(a.held, uid) // done with it, or its check is gone
		}
	}
	now := a.now()
	for uid, r := range a.runs {
		if now.Sub(r.seen) > forgetAfter {
			delete(a.runs, uid)
		}
	}
	a.forgetSights(jobs)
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

// inOrder sorts Jobs for reporting: the ended ones first, by their end, then
// those in progress, by their start. Downbeat takes a finish to end the run
// that started last, so when an older run's end and a newer run's start are
// found together, the end goes first and the newer run stays in progress.
// That is also best for runs that overlap. Times are whole seconds: of runs
// that ended together the one that started first goes first.
func inOrder(jobs []*batchv1.Job) []*batchv1.Job {
	slices.SortStableFunc(jobs, func(x, y *batchv1.Job) int {
		sx, sy := stateOf(x), stateOf(y)
		switch {
		case sx.Done != sy.Done:
			if sx.Done {
				return -1
			}
			return 1
		case sx.Done && !sx.FinishedAt.Equal(sy.FinishedAt):
			return sx.FinishedAt.Compare(sy.FinishedAt)
		}
		return startOf(x).Compare(startOf(y))
	})
	return jobs
}

func startOf(j *batchv1.Job) time.Time {
	if j.Status.StartTime == nil {
		return j.CreationTimestamp.Time
	}
	return j.Status.StartTime.Time
}

// reconcile reports what is new about one Job.
func (a *Agent) reconcile(ctx context.Context, j *batchv1.Job) {
	cjName, ok := ownerCronJob(j)
	if !ok {
		return
	}
	key := j.Namespace + "/" + cjName
	chk, ok := a.checks[key]
	if !ok {
		return // not watched, no check (yet), or skipped; looked at again after the next sync
	}
	if !a.backfilled[key] {
		a.held[j.UID] = j // it may be deleted before the answer is here
		return
	}
	if ctx.Err() != nil {
		return // stopping: the next agent reports it
	}
	s := stateOf(j)
	seen := a.runs[j.UID] != nil
	r := a.runOf(j)
	if !seen && s.Done && s.FinishedAt.Before(a.startedAt) {
		// An old Job, deleted just when lookBack listed the others: the cache
		// lets go of it before its delete event is here.
		r.started, r.finished = true, true
		return
	}
	if s.Started && !r.started && !s.Done {
		r.started = true
		r.startAt, r.clusterStart = a.sightOf(j, s).start, startOf(j)
		a.report(ctx, chk, j, downbeat.Start, s, r.startAt)
	}
	if s.Done && !r.finished {
		r.started, r.finished = true, true
		if s.FinishedAt.Before(a.startedAt) {
			a.log.Info("reporting a run that ended while the agent was not running", "job", j.Namespace+"/"+j.Name)
		}
		a.finish(ctx, chk, j, s, r.endedAt(s, a.sightOf(j, s).end))
	}
}

// finish reports the end of a run, with its exit code when a pod has one,
// and the failure reason and (when log capture is on) the last log lines.
func (a *Agent) finish(ctx context.Context, chk downbeat.Check, j *batchv1.Job, s runState, at time.Time) {
	kind := downbeat.Success
	if s.Failed {
		kind = downbeat.Fail
	}
	a.report(ctx, chk, j, kind, s, at)
}

// report queues the ping about a Job's start or end. A Job starts and ends
// once, and what the ping says of that is the same whoever sends it. So its id
// is made from the Job: if the agent before this one, or another one beside it,
// has reported the same, Downbeat drops the second ping.
func (a *Agent) report(ctx context.Context, chk downbeat.Check, j *batchv1.Job, kind string, s runState, at time.Time) {
	p := downbeat.Ping{URL: chk.PingURL, Kind: kind, RunID: j.Name, ID: string(j.UID) + "-" + kind, At: at}
	if kind != downbeat.Start {
		pods, err := a.podsOf(ctx, j)
		if ctx.Err() != nil {
			return // stopping: the next agent reports it, with its exit code
		}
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
			if ctx.Err() != nil {
				return // stopping: the next agent sends the whole log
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
