package agent

import (
	"context"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// After a restart the agent has to know which runs Downbeat has heard of. A
// ping carries its Job's name as run id, so the agent reads the newest pings
// of each check that has a Job in question, and marks the starts and ends it
// finds there as reported. What is left unmarked, reconcile reports.
const (
	// askAtOnce is how many checks' pings are read at the same time. Reading
	// is cheap for Downbeat; a cluster of 1,000 CronJobs is through in well
	// under a minute, and a check's own new runs wait only for its own answer.
	askAtOnce = 4
	askTries  = 3
	// settleAfter is how long after its own start the agent believes that
	// Downbeat has not heard of a run. Until then an agent that is just
	// stopping can still be sending its last pings (for flushFor at most).
	settleAfter = flushFor + 7*time.Second
	// timeRuleMargin is for when the pings cannot be read, see timeRule.
	timeRuleMargin = 30 * time.Second
)

// heard is which starts and ends of runs Downbeat has, by Job name.
type heard struct {
	starts, ends map[string]bool
	// The list holds the newest pings only. When it is full, anything
	// before its oldest ping may have been heard too.
	full   bool
	oldest time.Time
}

func newHeard(pings []downbeat.PingRecord) *heard {
	h := &heard{starts: map[string]bool{}, ends: map[string]bool{}, full: len(pings) >= downbeat.MaxPings}
	for _, p := range pings {
		if h.oldest.IsZero() || p.ReceivedAt.Before(h.oldest) {
			h.oldest = p.ReceivedAt
		}
		switch p.Kind {
		case downbeat.Start:
			h.starts[p.RunID] = true
		case downbeat.Success, downbeat.Fail:
			h.ends[p.RunID] = true
		}
	}
	return h
}

func (h *heard) start(j *batchv1.Job) bool {
	return h.starts[j.Name] || h.full && startOf(j).Before(h.oldest)
}

func (h *heard) end(j *batchv1.Job, at time.Time) bool {
	return h.ends[j.Name] || h.full && at.Before(h.oldest)
}

// answer is what ask found out about one check.
type answer struct {
	key, checkID string
	heard        *heard // nil: the pings could not be read
	settled      bool   // read late enough, see settleAfter
}

// lookBack handles a CronJob the first time its check is known. Its Jobs are
// reported from then on; first the agent asks what Downbeat has heard, if the
// CronJob has a Job for which that matters.
func (a *Agent) lookBack(ctx context.Context, key string, jobs []*batchv1.Job) {
	chk := a.checks[key]
	matters := false
	for _, j := range jobs {
		s := stateOf(j)
		matters = matters || s.Started && !s.Done || s.Done && a.now().Sub(s.FinishedAt) <= backfillWindow
	}
	if chk.LastPingAt == nil || !matters {
		a.release(ctx, key, jobs, newHeard(nil))
		return
	}
	a.asking[key] = true
	go a.ask(ctx, key, chk.ID, 0, nil)
}

// ask reads a check's newest pings after wait and hands the answer to the
// run loop. When that fails, before is the answer.
func (a *Agent) ask(ctx context.Context, key, checkID string, wait time.Duration, before *heard) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(wait):
	}
	an := answer{key: key, checkID: checkID, heard: before, settled: before != nil}
	a.askSlot <- struct{}{}
	for try := 1; ; try++ {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		at := a.now()
		pings, err := a.api.Pings(cctx, checkID)
		cancel()
		if err == nil {
			an.heard, an.settled = newHeard(pings), !at.Before(a.startedAt.Add(a.settle))
			break
		}
		if ctx.Err() != nil {
			break
		}
		if try == askTries {
			a.log.Warn("cannot read which runs Downbeat has heard of", "cronjob", key, "err", err)
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(try) * time.Second):
		}
	}
	<-a.askSlot
	select {
	case <-ctx.Done():
	case a.answers <- an:
	}
}

// answered goes on with a CronJob once ask has an answer.
func (a *Agent) answered(ctx context.Context, an answer) {
	delete(a.asking, an.key)
	chk, ok := a.checks[an.key]
	if !ok || a.backfilled[an.key] {
		return
	}
	jobs := a.jobsOf(an.key)
	if chk.ID != an.checkID { // deleted and made again meanwhile
		a.lookBack(ctx, an.key, jobs)
		return
	}
	if an.heard != nil && !an.settled && a.missing(jobs, an.heard) {
		a.asking[an.key] = true
		go a.ask(ctx, an.key, chk.ID, a.startedAt.Add(a.settle).Sub(a.now()), an.heard)
		return
	}
	a.release(ctx, an.key, jobs, an.heard)
}

// release marks what need not be reported about a CronJob's Jobs and reports
// the rest.
func (a *Agent) release(ctx context.Context, key string, jobs []*batchv1.Job, h *heard) {
	if h != nil {
		a.mark(jobs, h.start, h.end)
	} else {
		start, end := timeRule(a.checks[key])
		a.mark(jobs, start, end)
	}
	a.backfilled[key] = true
	for _, j := range inOrder(jobs) {
		delete(a.held, j.UID)
		a.reconcile(ctx, j)
	}
}

// mark notes the starts and ends that are not to be reported: those Downbeat
// has heard, and of the runs that ended before the agent started all but the
// latest, and that one too when it is too long ago.
func (a *Agent) mark(jobs []*batchv1.Job, start func(*batchv1.Job) bool, end func(*batchv1.Job, time.Time) bool) {
	latest := a.latestBefore(jobs)
	for _, j := range jobs {
		s, r := stateOf(j), a.runOf(j)
		switch {
		case s.Done && (end(j, s.FinishedAt) || s.FinishedAt.Before(a.startedAt) &&
			(j != latest || a.now().Sub(s.FinishedAt) > backfillWindow)):
			r.started, r.finished = true, true
		case s.Started && !s.Done && start(j):
			r.started = true
		}
	}
}

// missing reports whether h lacks something from before the agent started
// that it would report.
func (a *Agent) missing(jobs []*batchv1.Job, h *heard) bool {
	latest := a.latestBefore(jobs)
	for _, j := range jobs {
		s := stateOf(j)
		if j == latest && !h.end(j, s.FinishedAt) && a.now().Sub(s.FinishedAt) <= backfillWindow ||
			s.Started && !s.Done && startOf(j).Before(a.startedAt) && !h.start(j) {
			return true
		}
	}
	return false
}

// latestBefore is the last of the runs that ended before the agent started.
func (a *Agent) latestBefore(jobs []*batchv1.Job) *batchv1.Job {
	var latest *batchv1.Job
	for _, j := range inOrder(slices.Clone(jobs)) {
		if s := stateOf(j); s.Done && s.FinishedAt.Before(a.startedAt) {
			latest = j
		}
	}
	return latest
}

// timeRule guesses what Downbeat has heard from the check alone, for when its
// pings cannot be read. An end is unheard when it came well after the last
// ping, or at all after it while the check still is running: then the last
// ping was that run's start. A start is heard when the check is running and
// had a ping since. The cluster's times are whole seconds.
func timeRule(chk downbeat.Check) (start func(*batchv1.Job) bool, end func(*batchv1.Job, time.Time) bool) {
	running := chk.Status == "running"
	var last time.Time
	if chk.LastPingAt != nil {
		last = chk.LastPingAt.Truncate(time.Second)
	}
	start = func(j *batchv1.Job) bool { return running && !last.Before(startOf(j)) }
	end = func(_ *batchv1.Job, at time.Time) bool {
		if running {
			return at.Before(last)
		}
		return !at.After(last.Add(timeRuleMargin))
	}
	return start, end
}

// jobsOf lists a CronJob's Jobs, with those seen since the agent asked and
// deleted already.
func (a *Agent) jobsOf(key string) []*batchv1.Job {
	var out []*batchv1.Job
	add := func(j *batchv1.Job) {
		if cj, ok := ownerCronJob(j); ok && j.Namespace+"/"+cj == key {
			out = append(out, j)
			delete(a.held, j.UID)
		}
	}
	ns, _, _ := strings.Cut(key, "/")
	for _, l := range a.jobs {
		list, _ := l.Jobs(ns).List(labels.Everything())
		for _, j := range list {
			add(j)
		}
	}
	for _, j := range a.held {
		add(j)
	}
	return out
}
