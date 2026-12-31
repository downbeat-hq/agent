package agent

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// After a restart the agent has to know which runs Downbeat has heard of. A
// ping carries its Job's name as run id, so the agent reads the newest pings
// of each check that has a Job in question, and marks the starts and ends it
// finds there as reported. What is left unmarked, reconcile reports. Should
// Downbeat have it after all, it drops the ping, whose id is the same (see
// report): that covers a wrong guess, but only for 24 hours.
const (
	// askAtOnce is how many checks' pings are read at the same time. Reading
	// is cheap for Downbeat; a cluster of 1,000 CronJobs is through in well
	// under a minute, and a check's own new runs wait only for its own answer.
	askAtOnce = 4
	askTries  = 3
	// askEnough failed reads in a row, of any checks, end all reading until
	// the next sync: no run waits for minutes on a server that is away.
	askEnough = 8
	// settleAfter is how long after its own start the agent believes that
	// Downbeat has not heard of a run from justBefore that start. Until then
	// an agent that is just stopping can still be sending its last pings (for
	// flushFor at most).
	settleAfter = flushFor + 7*time.Second
	justBefore  = 30 * time.Second
	// timeRuleMargin and startDelay are for when the pings cannot be read,
	// see timeRule.
	timeRuleMargin = 30 * time.Second
	startDelay     = 2 * time.Second
)

var errAskNoMore = errors.New("reading pings failed too often")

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
	an := answer{key: key, checkID: checkID, heard: before, settled: before != nil}
	for try := 1; ; try++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		at := a.now()
		h, err := a.read(ctx, checkID)
		if err == nil {
			an.heard, an.settled = h, !at.Before(a.settledAt)
			break
		}
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errAskNoMore) {
			break
		}
		if permanent := downbeat.IsPermanent(err); permanent || try == askTries || a.askOnce.Load() {
			if !permanent {
				a.askOnce.Store(true)
			}
			a.log.Warn("cannot read which runs Downbeat has heard of", "cronjob", key, "err", err)
			break
		}
		wait = time.Duration(try) * time.Second
	}
	select {
	case <-ctx.Done():
	case a.answers <- an:
	}
}

// read reads a check's newest pings once it is its turn.
func (a *Agent) read(ctx context.Context, checkID string) (*heard, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case a.askSlot <- struct{}{}:
	}
	defer func() { <-a.askSlot }()
	if a.askFails.Load() >= askEnough {
		return nil, errAskNoMore
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pings, err := a.api.Pings(cctx, checkID)
	if err != nil {
		if !downbeat.IsPermanent(err) && a.askFails.Add(1) == askEnough && ctx.Err() == nil {
			a.log.Warn("cannot read pings, telling by time which runs Downbeat has heard of", "err", err)
		}
		return nil, err
	}
	a.askFails.Store(0)
	return newHeard(pings), nil
}

// answered goes on with a CronJob once ask has an answer.
func (a *Agent) answered(ctx context.Context, an answer) {
	a.reconcilePending(ctx) // what is held must be up to date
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
		go a.ask(ctx, an.key, chk.ID, a.settledAt.Sub(a.now()), an.heard)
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

// missing reports whether h lacks something that a stopping agent may be
// about to send: from just before this agent started, or the same second.
func (a *Agent) missing(jobs []*batchv1.Job, h *heard) bool {
	just := func(t time.Time) bool { return !t.Before(a.startedAt.Add(-justBefore)) && !t.After(a.startedAt) }
	latest := a.latestBefore(jobs)
	for _, j := range jobs {
		s := stateOf(j)
		if s.Done && just(s.FinishedAt) && (j == latest || s.FinishedAt.Equal(a.startedAt)) && !h.end(j, s.FinishedAt) ||
			s.Started && !s.Done && just(startOf(j)) && !h.start(j) {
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
// ping was that run's start, which can arrive some time after it, startDelay,
// when a very short run has ended. A start is heard when the check is running
// and had a ping since. The cluster's times are whole seconds.
func timeRule(chk downbeat.Check) (start func(*batchv1.Job) bool, end func(*batchv1.Job, time.Time) bool) {
	running := chk.Status == "running"
	var last time.Time
	if chk.LastPingAt != nil {
		last = chk.LastPingAt.Truncate(time.Second)
	}
	start = func(j *batchv1.Job) bool { return running && !last.Before(startOf(j)) }
	end = func(_ *batchv1.Job, at time.Time) bool {
		if running {
			return at.Before(last.Add(-startDelay))
		}
		return !at.After(last.Add(timeRuleMargin))
	}
	return start, end
}

// jobsOf lists a CronJob's Jobs.
func (a *Agent) jobsOf(key string) []*batchv1.Job {
	ns, _, _ := strings.Cut(key, "/")
	return slices.DeleteFunc(a.jobsIn(ns), func(j *batchv1.Job) bool {
		cj, ok := ownerCronJob(j)
		return !ok || j.Namespace+"/"+cj != key
	})
}
