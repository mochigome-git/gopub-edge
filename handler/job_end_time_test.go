package handler

import (
	"testing"
	"time"
)

// END_DATE_TIME_* registers d148..d153 for these tests.
func withEndRegisters(t *testing.T) {
	for suffix, reg := range map[string]string{
		"YEAR": "d148", "MONTH": "d149", "DAY": "d150", "HOUR": "d151", "MIN": "d152", "SEC": "d153",
	} {
		t.Setenv("CASE_JOB_END_DATE_TIME_"+suffix, reg)
	}
}

// frameWithEnd is a frame whose end registers hold the given wall clock.
func frameWithEnd(base map[string]any, end time.Time) map[string]any {
	base["d148"] = float64(end.Year())
	base["d149"] = float64(end.Month())
	base["d150"] = float64(end.Day())
	base["d151"] = float64(end.Hour())
	base["d152"] = float64(end.Minute())
	base["d153"] = float64(end.Second())
	return base
}

var (
	prevEnd = time.Date(2026, 12, 13, 17, 2, 10, 0, time.UTC) // previous job's end, still in the PLC
	newEnd  = time.Date(2026, 12, 14, 16, 10, 30, 0, time.UTC)
)

// The registers hold the previous job's end during the whole job; when the
// PLC writes the new end late, the job must NOT be posted with the old end
// (same job_ref as the previous job -> overwritten in job_summary).
func TestJobEndIgnoresPreviousJobsEnd(t *testing.T) {
	h := newJobHarness(t)
	withEndRegisters(t)
	t.Setenv("JOB_END_WAIT_SEC", "0")

	h.frame(0, frameWithEnd(off(0, 0), prevEnd)) // idle
	h.frame(time.Second, frameWithEnd(on(233, 10), prevEnd))
	h.frame(time.Second, frameWithEnd(on(233, 255), prevEnd))
	h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))
	h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))
	h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))

	if len(h.posted) != 1 {
		t.Fatalf("posted %d job(s), want 1", len(h.posted))
	}
	got := h.posted[0]["ended_at"]["ended_at"]
	if got == prevEnd.Format(plcLocalLayout) {
		t.Fatalf("job posted with the previous job's end %v", got)
	}
	if got != "2026-11-19T08:00:03Z" {
		t.Errorf("ended_at = %v, want the trigger drop time 2026-11-19T08:00:03Z", got)
	}
}

// A PLC that writes the new end a few seconds after the drop: the post
// waits for it (JOB_END_WAIT_SEC) and uses it.
func TestJobEndWaitsForLatePLCEnd(t *testing.T) {
	h := newJobHarness(t)
	withEndRegisters(t)
	t.Setenv("JOB_END_WAIT_SEC", "15")

	h.frame(0, frameWithEnd(off(0, 0), prevEnd))
	h.frame(time.Second, frameWithEnd(on(233, 255), prevEnd))
	for i := 0; i < 5; i++ { // debounce passes, end still old
		h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))
	}
	if len(h.posted) != 0 {
		t.Fatalf("posted before the PLC end time arrived")
	}
	h.frame(time.Second, frameWithEnd(off(233, 255), newEnd))
	if len(h.posted) != 1 {
		t.Fatalf("posted %d job(s), want 1", len(h.posted))
	}
	if got := h.posted[0]["ended_at"]["ended_at"]; got != newEnd.Format(plcLocalLayout) {
		t.Errorf("ended_at = %v, want %v", got, newEnd.Format(plcLocalLayout))
	}

	// next job: the registers now hold newEnd, which must count as stale
	h.frame(time.Second, frameWithEnd(on(200, 1), newEnd))
	if !h.sess.JobStaleEnd.Equal(newEnd) {
		t.Errorf("JobStaleEnd = %v, want %v", h.sess.JobStaleEnd, newEnd)
	}
}

// No new end ever comes: after JOB_END_WAIT_SEC the job still posts.
func TestJobEndFallsBackAfterWait(t *testing.T) {
	h := newJobHarness(t)
	withEndRegisters(t)
	t.Setenv("JOB_END_WAIT_SEC", "5")

	h.frame(0, frameWithEnd(off(0, 0), prevEnd))
	h.frame(time.Second, frameWithEnd(on(233, 255), prevEnd))
	for i := 0; i < 4; i++ {
		h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))
	}
	if len(h.posted) != 0 {
		t.Fatalf("posted before JOB_END_WAIT_SEC")
	}
	h.frame(2*time.Second, frameWithEnd(off(233, 255), prevEnd))
	if len(h.posted) != 1 {
		t.Fatalf("posted %d job(s) after the wait, want 1", len(h.posted))
	}
}

// The next job starting while the finished one waits for its end time is
// a new job, not a glitch: the finished job is posted, not merged.
func TestJobEndNextJobDuringWaitIsNotMerged(t *testing.T) {
	h := newJobHarness(t)
	withEndRegisters(t)
	t.Setenv("JOB_END_WAIT_SEC", "60")

	h.frame(0, frameWithEnd(off(0, 0), prevEnd))
	h.frame(time.Second, frameWithEnd(on(233, 255), prevEnd))
	for i := 0; i < 4; i++ {
		h.frame(time.Second, frameWithEnd(off(233, 255), prevEnd))
	}
	h.frame(time.Second, frameWithEnd(on(199, 3), prevEnd)) // next job
	if len(h.posted) != 1 {
		t.Fatalf("posted %d job(s), want the finished one posted", len(h.posted))
	}
	if v := h.posted[0]["total_output"]["total_output"]; v != float64(255) {
		t.Errorf("total_output = %v, want 255", v)
	}
	if !h.sess.JobInProgress || h.sess.JobEnding {
		t.Errorf("next job not started: JobInProgress=%v JobEnding=%v", h.sess.JobInProgress, h.sess.JobEnding)
	}
}

// With a PLC start time, an end before the start is never this job's.
func TestJobEndBeforePLCStartIgnored(t *testing.T) {
	h := newJobHarness(t)
	withEndRegisters(t)
	t.Setenv("JOB_END_WAIT_SEC", "0")
	h.sess.JobStartedFromPLC = true
	h.sess.JobStartedAt = time.Date(2026, 12, 14, 12, 56, 0, 0, time.UTC)
	h.sess.JobInProgress = true // restored after a restart, stale end unknown

	h.frame(0, frameWithEnd(on(233, 255), prevEnd))
	if h.sess.JobEndedFromPLC {
		t.Fatalf("took %v as the end of a job started %v", prevEnd, h.sess.JobStartedAt)
	}
}
