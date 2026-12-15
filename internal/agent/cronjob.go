package agent

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"

	"github.com/downbeat-hq/agent/internal/downbeat"
)

// Annotations on a CronJob that tune its check.
const (
	AnnotationMonitor    = "downbeat.sh/monitor"     // "false" leaves it out; "true" opts it in when opt-in is on
	AnnotationName       = "downbeat.sh/name"        // the check's name
	AnnotationGrace      = "downbeat.sh/grace"       // e.g. "10m" or "600"
	AnnotationMaxRuntime = "downbeat.sh/max-runtime" // e.g. "1h"; "0" for no limit
)

// watched reports whether the agent reports on cj.
func watched(cj *batchv1.CronJob, optIn bool) bool {
	v := strings.ToLower(strings.TrimSpace(cj.Annotations[AnnotationMonitor]))
	if optIn {
		return v == "true"
	}
	return v != "false"
}

// toDownbeat turns a CronJob into what the sync endpoint takes. Problems
// with annotations are returned as warnings; the annotation is then left
// out, so Downbeat keeps what it has.
func toDownbeat(cj *batchv1.CronJob) (downbeat.CronJob, []string) {
	out := downbeat.CronJob{Namespace: cj.Namespace, Name: cj.Name, Schedule: cj.Spec.Schedule}
	if cj.Spec.TimeZone != nil {
		out.TimeZone = *cj.Spec.TimeZone
	}
	if cj.Spec.Suspend != nil {
		out.Suspended = *cj.Spec.Suspend
	}
	var warns []string
	if v, ok := cj.Annotations[AnnotationName]; ok && strings.TrimSpace(v) != "" {
		n := strings.TrimSpace(v)
		out.CheckName = &n
	}
	if v, ok := cj.Annotations[AnnotationGrace]; ok {
		if s, err := seconds(v); err == nil {
			out.GraceSeconds = &s
		} else {
			warns = append(warns, fmt.Sprintf("%s: %v", AnnotationGrace, err))
		}
	}
	if v, ok := cj.Annotations[AnnotationMaxRuntime]; ok {
		if s, err := seconds(v); err == nil {
			out.MaxRuntimeSeconds = &s
		} else {
			warns = append(warns, fmt.Sprintf("%s: %v", AnnotationMaxRuntime, err))
		}
	} else if ads := cj.Spec.JobTemplate.Spec.ActiveDeadlineSeconds; ads != nil && *ads > 0 {
		s := *ads
		out.MaxRuntimeSeconds = &s
	}
	return out, warns
}

// seconds reads "90", "90s", "10m" or "1h30m".
func seconds(v string) (int64, error) {
	v = strings.TrimSpace(v)
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n < 0 {
			return 0, fmt.Errorf("%q is negative", v)
		}
		return n, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%q is not a duration like 10m or 1h", v)
	}
	return int64(d / time.Second), nil
}
