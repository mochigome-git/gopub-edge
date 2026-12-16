package utils

import (
	"testing"
	"time"

	"gopub-edge/internal/session"
)

// clock replaces remarkNow for a test; advance moves it forward.
type clock struct{ t time.Time }

func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func useClock(t *testing.T) *clock {
	c := &clock{t: time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)}
	old := remarkNow
	remarkNow = func() time.Time { return c.t }
	t.Cleanup(func() { remarkNow = old })
	return c
}

// batch feeds one fresh d26/d57 reading.
func batch(s *session.Session, remark, cause float64, uploading bool) {
	p := NewSafeJsonPayloads()
	p.Set("d26", remark)
	p.Set("d57", cause)
	RemarkMapping(p, s, uploading)
	if _, ok := p.Get("d57"); ok {
		panic("d57 not removed from payload")
	}
}

func cycle(s *session.Session, remark, cause float64) { batch(s, remark, cause, false) }

func carried(s *session.Session, remark float64, uploading bool) {
	p := NewSafeJsonPayloads()
	p.SetCarried("d26", remark)
	RemarkMapping(p, s, uploading)
}

func held(s *session.Session, key string) (any, bool) {
	m, ok := s.ProcessedPayloadsMap[key]
	if !ok {
		return nil, false
	}
	return m[key], true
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

// The ladder clears d26 and the cause the moment the upload is pressed.
// From then on the stored remark and cause are protected until the row is
// posted, however long the upload takes.
func TestUploadClearDoesNotWipeRemark(t *testing.T) {
	c := useClock(t)
	s := session.NewSession()
	cycle(s, 0, 0)
	cycle(s, 6, 2) // operator: dropped part, cause 2
	c.advance(5 * time.Second)

	batch(s, 0, 0, true) // upload pressed: ladder clears in the same scan
	for i := 0; i < 200; i++ {
		c.advance(100 * time.Millisecond)
		batch(s, 0, 0, true)
	}
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("remark = %v, want 6 at upload", v)
	}
	if v, _ := held(s, "ch1_cause"); v != 2 {
		t.Fatalf("cause = %v, want 2 at upload", v)
	}
	post(s)
	cycle(s, 0, 0)
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("next row remark = %v, want 0", v)
	}
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause kept for the next row")
	}
}

// msp can read d26 a moment before the upload trigger: the upload's own
// clear arrives one batch before the trigger does. Within the grace period
// it must not count as an operator clear.
func TestClearJustBeforeTriggerIsTheUploads(t *testing.T) {
	c := useClock(t)
	s := session.NewSession()
	cycle(s, 27, 0) // print test
	c.advance(3 * time.Second)
	cycle(s, 0, 0) // cleared, trigger not seen yet
	c.advance(200 * time.Millisecond)
	batch(s, 0, 0, true) // trigger arrives
	c.advance(10 * time.Second)
	batch(s, 0, 0, true)
	if v, _ := held(s, "ch1_remark"); v != 27 {
		t.Fatalf("remark = %v, want 27", v)
	}
}

// An operator who clears a wrong remark to 0 before the upload gets a good
// part.
func TestOperatorClearBeforeUpload(t *testing.T) {
	c := useClock(t)
	s := session.NewSession()
	cycle(s, 6, 2)
	c.advance(2 * time.Second)
	cycle(s, 0, 0) // operator clears it
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("cleared before the grace period: remark = %v", v)
	}
	c.advance(RemarkClearGrace())
	cycle(s, 0, 0)
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("remark = %v, want 0 after an operator clear", v)
	}
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause kept after an operator clear")
	}
	c.advance(time.Second)
	batch(s, 0, 0, true) // upload
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("remark = %v, want 0 at upload", v)
	}
}

// A clear that is undone (operator picks another code) or a 0 that only
// flickers leaves the code stored.
func TestBriefZeroBeforeUploadKeepsCode(t *testing.T) {
	c := useClock(t)
	s := session.NewSession()
	cycle(s, 6, 0)
	cycle(s, 0, 0)
	c.advance(500 * time.Millisecond)
	cycle(s, 27, 0) // corrected to print test
	c.advance(RemarkClearGrace())
	cycle(s, 27, 0)
	if v, _ := held(s, "ch1_remark"); v != 27 {
		t.Fatalf("remark = %v, want 27", v)
	}
}

// Carried zeros never clear a stored code, uploading or not.
func TestCarriedZeroDoesNotClearReject(t *testing.T) {
	c := useClock(t)
	s := session.NewSession()
	cycle(s, 6, 0)
	for i := 0; i < 100; i++ {
		c.advance(time.Second)
		carried(s, 0, false)
	}
	if v, _ := held(s, "ch1_remark"); v != 6 {
		t.Fatalf("carried zeros cleared the reject: remark = %v, want 6", v)
	}
}

// The cause register may reset while the reject is still shown: the cause
// stays with the remark.
func TestCauseLatchedWithRemark(t *testing.T) {
	useClock(t)
	s := session.NewSession()
	cycle(s, 0, 2) // good part: a stale cause is not sent
	if _, ok := held(s, "ch1_cause"); ok {
		t.Fatal("cause sent with a good remark")
	}
	cycle(s, 5, 2)
	cycle(s, 5, 0)
	if v, _ := held(s, "ch1_cause"); v != 2 {
		t.Fatalf("cause = %v, want 2", v)
	}
}

// A code the PLC still shows after its row went out is not posted again
// with the next row; it counts again once the PLC has read 0.
func TestPostedRejectNotRepeated(t *testing.T) {
	useClock(t)
	s := session.NewSession()
	cycle(s, 6, 0)
	post(s)
	for i := 0; i < 10; i++ {
		cycle(s, 6, 0) // PLC still shows the posted code
	}
	if v, _ := held(s, "ch1_remark"); v != 0 {
		t.Fatalf("posted reject repeated: remark = %v, want 0", v)
	}
	carried(s, 0, false) // a carried 0 does not re-arm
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

// With no reject stored, a carried value is still stored, so the channel
// keeps reporting a remark (good_count/total_count depend on it).
func TestCarriedRemarkStillReported(t *testing.T) {
	s := session.NewSession()
	carried(s, 0, false)
	if v, ok := held(s, "ch1_remark"); !ok || v != 0 {
		t.Fatalf("remark = %v (%v), want 0 present", v, ok)
	}
}
