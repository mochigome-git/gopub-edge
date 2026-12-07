// case_mcs_state_report.go
package handler

import (
	"log"
	"strconv"
	"strings"
	"time"

	"gopub-edge/internal/session"
	"gopub-edge/patch"
)

// The mcsState case only posts machine_state when the state changes. The
// dashboard timeline (get_machine_timeline) leaves a blank "no data" gap
// after the device was marked offline until the next machine_state row,
// so an idle machine that never changes state shows nothing for hours.
//
// To fill that gap the current state is posted again:
//   - every CASE_MCS_STATE_REPORT_SEC seconds (default 60, 0 = off), and
//   - right away when the EMQX link comes back after being down.
//
// A re-send carries only machine_state. The DB trigger treats a repeated
// state as "same state continuing", so OEE intervals are unchanged. While
// EMQX is down nothing is re-sent, so the outbox doesn't fill up with
// copies; real transitions are still queued as before.
const (
	mcsReportKey         = "REPORT_SEC"
	mcsReportDefault     = 60 * time.Second
	mcsReportMinInterval = 5 * time.Second
)

// stateLinkOnline is swapped out in tests.
var stateLinkOnline = patch.Online

// loadStateReportInterval reads CASE_MCS_STATE_REPORT_SEC.
func loadStateReportInterval(tr map[string]string) time.Duration {
	raw, ok := tr[mcsReportKey]
	if !ok || strings.TrimSpace(raw) == "" {
		return mcsReportDefault
	}
	sec, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || sec < 0 {
		warnLotOnce("handleMCSStateCase: CASE_MCS_STATE_REPORT_SEC=" + raw + " is not a number of seconds — using 60")
		return mcsReportDefault
	}
	if sec == 0 {
		return 0
	}
	d := time.Duration(sec * float64(time.Second))
	if d < mcsReportMinInterval {
		d = mcsReportMinInterval
	}
	return d
}

// stateReportDue decides whether the unchanged state should be posted again
// and, if so, stores it in the session and returns the keys to publish.
func stateReportDue(sess *session.Session, every time.Duration, online bool, now time.Time) []string {
	sess.Mutex.Lock()
	state := sess.MachineState
	wasUp := sess.StateLinkUp
	sess.StateLinkUp = online
	last := sess.LastStateReport
	sess.Mutex.Unlock()

	if state == "" || !online {
		return nil
	}
	reason := ""
	switch {
	case !wasUp && !last.IsZero():
		reason = "EMQX link back"
	case every > 0 && now.Sub(last) >= every:
		reason = "periodic"
	default:
		return nil
	}
	log.Printf("handleMCSStateCase: re-sending %s (%s)", state, reason)
	storeJobFieldToSession(sess, "machine_state", state)
	return []string{"machine_state"}
}

func markStateReported(sess *session.Session, online bool, now time.Time) {
	sess.Mutex.Lock()
	sess.LastStateReport = now
	sess.StateLinkUp = online
	sess.Mutex.Unlock()
}
