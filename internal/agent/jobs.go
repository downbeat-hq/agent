package agent

import (
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
)

// ownerCronJob returns the name of the CronJob that made job.
func ownerCronJob(job *batchv1.Job) (string, bool) {
	for _, o := range job.OwnerReferences {
		if o.Kind == "CronJob" && strings.HasPrefix(o.APIVersion, "batch/") && o.Controller != nil && *o.Controller {
			return o.Name, true
		}
	}
	return "", false
}

// runState is where a Job is, as far as Downbeat cares.
type runState struct {
	Started    bool
	Done       bool
	Failed     bool
	FinishedAt time.Time
	Reason     string // why it failed, from the Failed condition
}

func stateOf(job *batchv1.Job) runState {
	var s runState
	s.Started = job.Status.StartTime != nil
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		switch c.Type {
		case batchv1.JobComplete:
			s.Done = true
			s.FinishedAt = c.LastTransitionTime.Time
		case batchv1.JobFailed:
			s.Done, s.Failed = true, true
			s.FinishedAt = c.LastTransitionTime.Time
			s.Reason = strings.TrimSpace(c.Reason + ": " + c.Message)
		}
	}
	if s.Done && job.Status.CompletionTime != nil && !s.Failed {
		s.FinishedAt = job.Status.CompletionTime.Time
	}
	return s
}

// exitCode picks the exit code of a Job's run from its pods: the newest
// pod's first non-zero container exit code, or 0 when all its containers
// exited 0. It returns false when no pod has finished containers, e.g. when
// the Job was stopped by its deadline before a pod ended.
func exitCode(pods []corev1.Pod) (int, bool) {
	var newest *corev1.Pod
	for i := range pods {
		p := &pods[i]
		if !finishedContainers(p) {
			continue
		}
		if newest == nil || p.CreationTimestamp.After(newest.CreationTimestamp.Time) {
			newest = p
		}
	}
	if newest == nil {
		return 0, false
	}
	for _, cs := range newest.Status.ContainerStatuses {
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			return int(t.ExitCode), true
		}
	}
	return 0, true
}

func finishedContainers(p *corev1.Pod) bool {
	if len(p.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.State.Terminated == nil {
			return false
		}
	}
	return true
}

// newestPod is the pod whose logs a report includes.
func newestPod(pods []corev1.Pod) *corev1.Pod {
	var newest *corev1.Pod
	for i := range pods {
		if newest == nil || pods[i].CreationTimestamp.After(newest.CreationTimestamp.Time) {
			newest = &pods[i]
		}
	}
	return newest
}

func failureLine(job *batchv1.Job, s runState, code int, haveCode bool) string {
	what := "Job " + job.Namespace + "/" + job.Name
	switch {
	case s.Failed && s.Reason != "":
		what += " failed: " + s.Reason
	case s.Failed:
		what += " failed"
	default:
		what += " succeeded"
	}
	if haveCode {
		what += fmt.Sprintf(" (exit code %d)", code)
	}
	return what
}
