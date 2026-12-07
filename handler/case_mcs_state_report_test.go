package handler

import (
	"testing"
	"time"

	"gopub-edge/config"
	"gopub-edge/internal/session"
)

func TestLoadStateReportInterval(t *testing.T) {
	cases := map[string]time.Duration{
		"":    60 * time.Second,
		"30":  30 * time.Second,
		"0":   0,
		"1":   mcsReportMinInterval,
		"abc": 60 * time.Second,
		"-5":  60 * time.Second,
	}
	for raw, want := range cases {
		tr := map[string]string{}
		if raw != "" {
			tr[mcsReportKey] = raw
		}
		if got := loadStateReportInterval(tr); got != want {
			t.Errorf("REPORT_SEC=%q: got %v, want %v", raw, got, want)
		}
	}
}

func TestStateReportDue(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	sess := newLotSession()

	// No state yet: nothing to repeat.
	if keys := stateReportDue(sess, time.Minute, true, t0); keys != nil {
		t.Fatalf("no state: got %v", keys)
	}

	sess.MachineState = mcsStateIdle
	markStateReported(sess, true, t0) // the transition itself was posted

	if keys := stateReportDue(sess, time.Minute, true, t0.Add(30*time.Second)); keys != nil {
		t.Fatalf("before interval: got %v", keys)
	}
	keys := stateReportDue(sess, time.Minute, true, t0.Add(61*time.Second))
	if len(keys) != 1 || keys[0] != "machine_state" {
		t.Fatalf("after interval: got %v", keys)
	}
	if got := sess.ProcessedPayloadsMap["machine_state"]["machine_state"]; got != mcsStateIdle {
		t.Fatalf("stored state = %v", got)
	}
	markStateReported(sess, true, t0.Add(61*time.Second))

	// EMQX down: never re-send, even when the interval passed.
	if keys := stateReportDue(sess, time.Minute, false, t0.Add(5*time.Minute)); keys != nil {
		t.Fatalf("offline: got %v", keys)
	}
	// Link back: re-send at once, even with the periodic re-send off.
	if keys := stateReportDue(sess, 0, true, t0.Add(5*time.Minute+time.Second)); len(keys) != 1 {
		t.Fatalf("link back: got %v", keys)
	}
	markStateReported(sess, true, t0.Add(5*time.Minute+time.Second))
	// Periodic off and link steady: nothing.
	if keys := stateReportDue(sess, 0, true, t0.Add(time.Hour)); keys != nil {
		t.Fatalf("disabled: got %v", keys)
	}
}

// An idle machine (run bit steady 0) keeps being reported.
func TestMCSStateIdleIsRepeated(t *testing.T) {
	t.Setenv(mcsStateFieldPrefix+"RUN_START", "m1440")
	t.Setenv(mcsStateFieldPrefix+mcsReportKey, "5")
	prev := stateLinkOnline
	stateLinkOnline = func() bool { return true }
	defer func() { stateLinkOnline = prev }()

	sess := session.NewSession() // processPatch needs the full session
	frame := lotFrame(map[string]any{"m1440": float64(0)})

	handleMCSStateCase(sess, lotTK, frame, nil, config.AppConfig{}, nil)
	if sess.MachineState != mcsStateIdle {
		t.Fatalf("state = %q, want idle", sess.MachineState)
	}
	first := sess.LastStateReport
	if first.IsZero() {
		t.Fatal("transition not marked as reported")
	}

	// Pretend the last post was long ago; the next unchanged frame re-sends.
	sess.LastStateReport = first.Add(-time.Minute)
	handleMCSStateCase(sess, lotTK, frame, nil, config.AppConfig{}, nil)
	if !sess.LastStateReport.After(first.Add(-time.Minute)) {
		t.Fatal("idle state was not re-sent")
	}
}

// Separate START/STOP bits: a restart while idle (both bits 0, nothing
// restored) reports idle at once instead of waiting for a press.
func TestMCSStateEdgeColdStartIsIdle(t *testing.T) {
	t.Setenv(mcsStateFieldPrefix+"RUN_START", "m1440")
	t.Setenv(mcsStateFieldPrefix+"RUN_STOP", "m1680")
	prev := stateLinkOnline
	stateLinkOnline = func() bool { return true }
	defer func() { stateLinkOnline = prev }()

	sess := session.NewSession()
	frame := lotFrame(map[string]any{"m1440": float64(0), "m1680": float64(0)})
	handleMCSStateCase(sess, lotTK, frame, nil, config.AppConfig{}, nil)
	if sess.MachineState != mcsStateIdle {
		t.Fatalf("state = %q, want idle", sess.MachineState)
	}

	// A START press afterwards still starts the machine.
	handleMCSStateCase(sess, lotTK, lotFrame(map[string]any{"m1440": float64(1), "m1680": float64(0)}), nil, config.AppConfig{}, nil)
	if sess.MachineState != mcsStateRunning {
		t.Fatalf("after START: state = %q, want running", sess.MachineState)
	}
}

// A run request restored from disk is reported as running after a restart.
func TestMCSStateEdgeColdStartRestoredRunning(t *testing.T) {
	t.Setenv(mcsStateFieldPrefix+"RUN_START", "m1440")
	t.Setenv(mcsStateFieldPrefix+"RUN_STOP", "m1680")
	prev := stateLinkOnline
	stateLinkOnline = func() bool { return true }
	defer func() { stateLinkOnline = prev }()

	sess := session.NewSession()
	sess.RunRequested = true // as loadState restores it
	handleMCSStateCase(sess, lotTK, lotFrame(map[string]any{"m1440": float64(0), "m1680": float64(0)}), nil, config.AppConfig{}, nil)
	if sess.MachineState != mcsStateRunning {
		t.Fatalf("state = %q, want running", sess.MachineState)
	}
}
