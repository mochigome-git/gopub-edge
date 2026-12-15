// job_end_time.go — keep a stale PLC end time out of a job.
//
// The END_DATE_TIME_* registers are written by the PLC when a job
// completes and then keep that value until the next completion. So while
// a job runs, and for as long after the trigger drops as the PLC takes to
// write the new end, they still hold the PREVIOUS job's end. The job case
// used to accept any readable end, on ON frames too, so a PLC that wrote
// the new end later than the end debounce (or not at all) got the job
// posted with the previous job's end time. Downstream that loses the job:
//
//   - job_ref is <product_code>-<end time> (or gokafka-raw's
//     auto-<device>-<end unix>), the same ref as the previous job, and
//     gokafka-raw's insert is ON CONFLICT (tenant_id, job_ref) DO UPDATE,
//     so the new job overwrites the previous job's quantities and meta
//     instead of becoming a row of its own;
//   - or ended_at < started_at, which job_summary_time_check rejects
//     (23514, not retried, dead-lettered).
//
// Now:
//   - the end value seen while idle and on the job's first frame is kept
//     as JobStaleEnd; a read equal to it is not this job's end;
//   - with a PLC start time, an end before the start is not this job's end;
//   - once the end is confirmed, the post waits up to JOB_END_WAIT_SEC
//     (default 15, 0 = off) more for the PLC's new end time before falling
//     back to the time the trigger dropped. Only when END_DATE_TIME_* is
//     configured.
package handler

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

const endDateTimePrefix = "END_DATE_TIME_"

// readJobEnd reads the END_DATE_TIME_* group, if configured and complete.
func readJobEnd(jsonPayloads *utils.SafeJsonPayloads) (time.Time, bool) {
	return readDateTime(jsonPayloads, utils.GetKeyTransformationsFromEnv(jobFieldPrefix), endDateTimePrefix)
}

// jobEndConfigured reports whether this edge maps END_DATE_TIME_* at all.
func jobEndConfigured() bool {
	_, ok := utils.GetKeyTransformationsFromEnv(jobFieldPrefix)[endDateTimePrefix+"YEAR"]
	return ok
}

// noteStaleJobEnd remembers the end the registers hold outside a job.
func noteStaleJobEnd(sess *session.Session, jsonPayloads *utils.SafeJsonPayloads) {
	if t, ok := readJobEnd(jsonPayloads); ok {
		sess.Mutex.Lock()
		sess.JobStaleEnd = t
		sess.Mutex.Unlock()
	}
}

// captureJobEnd stores an end read from this frame if it can be this
// job's end. Returns true when one was stored.
func captureJobEnd(sess *session.Session, jsonPayloads *utils.SafeJsonPayloads) bool {
	t, ok := readJobEnd(jsonPayloads)
	if !ok {
		return false
	}
	sess.Mutex.Lock()
	defer sess.Mutex.Unlock()
	if !sess.JobStaleEnd.IsZero() && t.Equal(sess.JobStaleEnd) {
		return false // still the previous job's end
	}
	if sess.JobStartedFromPLC && t.Before(sess.JobStartedAt) {
		if !sess.JobEndStaleLogged {
			log.Printf("handleJobCase: ignoring PLC end time %s, it is before this job's start %s",
				t.Format(plcLocalLayout), sess.JobStartedAt.Format(plcLocalLayout))
			sess.JobEndStaleLogged = true
		}
		return false
	}
	sess.JobEndedAt = t
	sess.JobEndedFromPLC = true
	return true
}

// jobEndWait is how long after the trigger drops the post may wait for
// the PLC's new end time: JOB_END_WAIT_SEC, default 15 s, 0 = no wait.
func jobEndWait() time.Duration {
	if v, err := strconv.ParseFloat(strings.TrimSpace(os.Getenv("JOB_END_WAIT_SEC")), 64); err == nil && v >= 0 {
		return time.Duration(v * float64(time.Second))
	}
	return 15 * time.Second
}
