package agent

import (
	"time"

	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A ping says how long ago its event was, for the run time. There are two
// clocks to tell that from:
//
//   - The agent's own, from when it saw the Job start or end. No other clock can
//     put that wrong, and it is exact to a fraction of a second.
//   - The cluster's times in the Job: whole seconds, by a clock that can differ
//     from the agent's.
//
// So the agent goes by what it saw. The cluster's times are for what it did not
// see happen: the state in which it finds a Job when it starts (saw), and the
// end of a run that it saw late (endedAt).

// sight is when a Job started and ended, by the agent's clock. Zero is not yet.
type sight struct {
	start, end time.Time
	last       time.Time // the Job's latest change
}

// seenLate is how much later than the cluster's times say the agent must have
// seen a run's end for them to be more exact. They are whole seconds.
const seenLate = 2 * time.Second

// saw notes a Job's state, where found says that the Job was there when the
// agent started. The caller holds pendingMu.
func (a *Agent) saw(j *batchv1.Job, found bool) {
	now := a.now()
	at := func(cluster time.Time) time.Time {
		if ago := now.Sub(cluster); found && !cluster.IsZero() && ago > 0 {
			return now.Add(-ago) // keeps the monotonic reading
		}
		return now
	}
	si := a.sights[j.UID]
	s := stateOf(j)
	if s.Started && si.start.IsZero() {
		si.start = at(startOf(j))
	}
	if s.Done && si.end.IsZero() {
		si.end = at(s.FinishedAt)
	}
	si.last = now
	a.sights[j.UID] = si
}

// sightOf is what the agent saw of a Job in state s. A state that is in the
// cache but was not handed to the agent yet is from now.
func (a *Agent) sightOf(j *batchv1.Job, s runState) sight {
	a.pendingMu.Lock()
	si := a.sights[j.UID]
	a.pendingMu.Unlock()
	if s.Started && si.start.IsZero() {
		si.start = a.now()
	}
	if s.Done && si.end.IsZero() {
		si.end = a.now()
	}
	return si
}

// forgetSights drops what the agent saw of Jobs that are gone for forgetAfter.
func (a *Agent) forgetSights(jobs []*batchv1.Job) {
	there := make(map[types.UID]bool, len(jobs))
	for _, j := range jobs {
		there[j.UID] = true
	}
	now := a.now()
	a.pendingMu.Lock()
	defer a.pendingMu.Unlock()
	for uid, si := range a.sights {
		if !there[uid] && now.Sub(si.last) > forgetAfter {
			delete(a.sights, uid)
		}
	}
}

// endedAt is when a run ended that the agent saw end at seen. When the agent
// was cut off from the cluster it sees the end late. If it has reported the
// start, the end is as long after that as it is by the cluster's times: the
// difference of two of them is right even if that clock is not.
func (r *run) endedAt(s runState, seen time.Time) time.Time {
	if took := s.FinishedAt.Sub(r.clusterStart); !r.startAt.IsZero() && took >= 0 {
		if at := r.startAt.Add(took); seen.Sub(at) > seenLate {
			return at
		}
	}
	return seen
}
