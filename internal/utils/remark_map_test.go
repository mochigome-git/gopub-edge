package utils

import (
	"testing"

	"gopub-edge/internal/session"
)

func cycle(s *session.Session, remark, cause float64) {
	p := NewSafeJsonPayloads()
	p.Set("d26", remark)
	p.Set("d57", cause)
	RemarkMapping(p, s)
	if _, ok := p.Get("d57"); ok {
		panic("d57 not removed from payload")
	}
}

func held(s *session.Session, key string) (any, bool) {
	m, ok := s.ProcessedPayloadsMap[key]
	if !ok {
		return nil, false
	}
	return m[key], true
}

func TestCauseLatchedWithRemark(t *testing.T) {
	s := session.NewSession()

	// Good part: no cause sent even if the register has a stale value.
	cycle(s, 0, 2)
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause sent with a good remark")
	}

	// Reject with cause 2.
	cycle(s, 5, 2)
	if v, _ := held(s, "ch1_cause"); v != 2 {
		t.Fatalf("cause = %v, want 2", v)
	}

	// PLC resets the cause register while the reject is still latched.
	cycle(s, 5, 0)
	if v, _ := held(s, "ch1_cause"); v != 2 {
		t.Fatalf("cause dropped while reject held: %v", v)
	}

	// Remark goes back to 0: reject and cause stay until the row is posted.
	for i := 0; i < NormalConfirmCycles*20; i++ {
		cycle(s, 0, 0)
		if v, _ := held(s, "ch1_cause"); v != 2 {
			t.Fatalf("cycle %d: cause dropped before the row was posted: %v", i, v)
		}
	}
	post(s)
	cycle(s, 0, 0)
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause kept after the row was posted")
	}
}

// post does what processPatch does after publishing a row.
func post(s *session.Session) {
	data := map[string]any{}
	for _, key := range []string{"ch1_remark", "ch1_cause"} {
		if v, ok := held(s, key); ok {
			data[key] = v
		}
		delete(s.ProcessedPayloadsMap, key)
	}
	MarkRemarksPosted(s, data)
}

// Carry-forward fills d26 into every batch with its last value. A carried 0
// is not a new normal reading and must not clear a latched reject, however
// many batches repeat it before the upload.
func TestCarriedZeroDoesNotClearReject(t *testing.T) {
	s := session.NewSession()

	cycle(s, 6, 0) // dropped part (code 6), received fresh
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("remark = %v, want 6", v)
	}

	cycle(s, 0, 0) // the PLC really sent 0 once
	for i := 0; i < NormalConfirmCycles*20; i++ {
		p := NewSafeJsonPayloads()
		p.SetCarried("d26", 0.0)
		RemarkMapping(p, s)
	}
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("carried zeros cleared the reject: remark = %v, want 6", v)
	}

	// Fresh zeros don't clear it either: it stays until the row is posted.
	for i := 0; i < NormalConfirmCycles*20; i++ {
		cycle(s, 0, 0)
	}
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("fresh zeros cleared the reject: remark = %v, want 6", v)
	}
}

// Cycle mode cuts a batch on every fast MCS scan: a reject the PLC shows
// for a moment and resets must still reach the weight row (it was cleared
// to 0 after 5 batches, about a second, long before the upload).
func TestShortRejectReachesRow(t *testing.T) {
	s := session.NewSession()
	cycle(s, 0, 0)
	cycle(s, 27, 0) // print test, one scan only
	for i := 0; i < 500; i++ {
		cycle(s, 0, 0)
	}
	if v, _ := held(s, "ch1_remark"); v != 27 {
		t.Fatalf("remark = %v, want 27 at upload", v)
	}
	post(s)
	cycle(s, 0, 0)
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("next row remark = %v, want 0", v)
	}
}

// A code the PLC still shows after its row went out is not posted again
// with the next row; it counts again once the PLC has read 0.
func TestPostedRejectNotRepeated(t *testing.T) {
	s := session.NewSession()
	cycle(s, 6, 0)
	post(s)
	for i := 0; i < 10; i++ {
		cycle(s, 6, 0) // PLC still shows the posted code
	}
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("posted reject repeated: remark = %v, want 0", v)
	}
	// carried 0 does not re-arm, a fresh 0 does
	p := NewSafeJsonPayloads()
	p.SetCarried("d26", 0.0)
	RemarkMapping(p, s)
	cycle(s, 6, 0)
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("carried 0 re-armed: remark = %v, want 0", v)
	}
	cycle(s, 0, 0)
	cycle(s, 6, 0) // a new reject with the same code
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("new reject after reset: remark = %v, want 6", v)
	}
	post(s)
	cycle(s, 27, 0) // a different code is a new reject straight away
	if v, _ := held(s, "ch1_remark"); v != 27 {
		t.Fatalf("different code: remark = %v, want 27", v)
	}
}

// With no reject latched, a carried value is still stored, so the channel
// keeps reporting a remark (good_count/total_count depend on it).
func TestCarriedRemarkStillReported(t *testing.T) {
	s := session.NewSession()
	p := NewSafeJsonPayloads()
	p.SetCarried("d26", 0.0)
	RemarkMapping(p, s)
	if v, ok := held(s, "ch1_remark"); !ok || v != 0 {
		t.Fatalf("remark = %v (%v), want 0 present", v, ok)
	}
}
