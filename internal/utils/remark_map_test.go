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

	// Remark goes back to 0: cause stays until the remark clears.
	for i := 0; i < NormalConfirmCycles-1; i++ {
		cycle(s, 0, 0)
		if v, _ := held(s, "ch1_cause"); v != 2 {
			t.Fatalf("cycle %d: cause dropped before remark cleared: %v", i, v)
		}
	}
	cycle(s, 0, 0)
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause kept after remark cleared")
	}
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

	// Fresh zeros still clear it after NormalConfirmCycles in total.
	for i := 0; i < NormalConfirmCycles-1; i++ {
		cycle(s, 0, 0)
	}
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("remark = %v, want 0 after %d fresh zeros", v, NormalConfirmCycles)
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
