package handler

import (
	"testing"
	"time"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
	"gopub-edge/model"
)

func msgs(addrs ...string) []model.Message {
	out := make([]model.Message, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, model.Message{Address: a})
	}
	return out
}

func seedCache(keys ...string) {
	batchCache = &registerCache{vals: map[string]carriedValue{}}
	for _, k := range keys {
		batchCache.vals[k] = carriedValue{v: 1.0, at: time.Now()}
	}
}

func TestHeldPatchWaitsForEveryRegister(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "5")
	seedCache("d1010", "d2870", "d26")
	s := session.NewSession()
	posted := 0
	post := func() { posted++ }

	// upload condition met on an MCS-only batch
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, post)
	if posted != 0 || !s.PatchHeld {
		t.Fatalf("posted=%d held=%v, want held", posted, s.PatchHeld)
	}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010", "d26"), true, post)
	if posted != 0 {
		t.Fatal("posted before d2870 was re-sent")
	}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010", "d2870"), true, post)
	if posted != 1 || s.PatchHeld {
		t.Fatalf("posted=%d held=%v, want posted once", posted, s.PatchHeld)
	}
}

func TestHeldPatchTimesOut(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "0.05")
	seedCache("d1010", "d9999")
	s := session.NewSession()
	posted := 0
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() { posted++ })
	time.Sleep(60 * time.Millisecond)
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), false, func() { posted++ })
	if posted != 1 {
		t.Fatalf("posted=%d, want 1 after the max wait", posted)
	}
}

func TestHeldPatchOff(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "0")
	seedCache("d1010", "d9999")
	s := session.NewSession()
	posted := 0
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() { posted++ })
	if posted != 1 || s.PatchHeld {
		t.Fatal("CASE_PATCH_WAIT_SEC=0 must post at once")
	}
}

func TestHeldRowFlushedWhenNextPartStarts(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "5")
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH1", "m3330")
	seedCache("d1010", "d2870")
	s := session.NewSession()
	posted := 0
	post := func() { posted++ }
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, post)

	// a carried 1 is not a new part
	p := utils.NewSafeJsonPayloads()
	p.SetCarried("m3330", 1.0)
	flushHeldIfNewPart(s, p, post)
	if posted != 0 {
		t.Fatal("a carried trigger flushed the held row")
	}

	p = utils.NewSafeJsonPayloads()
	p.Set("m3330", 1.0)
	flushHeldIfNewPart(s, p, post)
	if posted != 1 || s.PatchHeld {
		t.Fatalf("posted=%d held=%v, want flushed", posted, s.PatchHeld)
	}
}

func TestHeldRowTakesOwnLateWeightOnly(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "5")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_weightch1_ch1_weighing", "d6364")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_weightch3_ch3_weighing", "d6564")
	seedCache("d1010", "d9999")
	s := session.NewSession()
	s.ProcessedPayloadsMap["weightch1_"] = map[string]any{"ch1_weighing": 47.28}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() {})

	p := utils.NewSafeJsonPayloads()
	p.Set("d6364", 99.0) // ch1 already captured: must not change
	p.Set("d6564", 47.17)
	heldPatch(s, p, msgs("d6364", "d6564"), true, func() {})

	if got := s.ProcessedPayloadsMap["weightch1_"]["ch1_weighing"]; got != 47.28 {
		t.Fatalf("ch1_weighing = %v, want 47.28 kept", got)
	}
	if got := s.ProcessedPayloadsMap["weightch3_"]["ch3_weighing"]; got != 47.17 {
		t.Fatalf("ch3_weighing = %v, want late 47.17", got)
	}
	if _, ok := s.ProcessedPayloadsMap["weightch2_"]["ch2_weighing"]; ok {
		t.Fatal("ch2 got a weight from another channel")
	}
}

// Values the PLC writes after the part (reset to 0, next settings) must not
// overwrite the held row; missing fields are filled with the first value.
func TestHeldRowNotOverwrittenAfterReset(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "5")
	seedCache("d1010", "d9999")
	s := session.NewSession()
	s.ProcessedPayloadsMap["do1"] = map[string]any{"do1": 10.0}
	s.ProcessedPayloadsMap["ch1_remark"] = map[string]any{"ch1_remark": 6}
	s.ProcessedPayloadsMap["ch2_remark"] = map[string]any{"ch2_remark": 0}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() {})

	// next batch: do reset to 0, ch1 remark cleared, ch2 reject arrives
	// late, ink_lot appears for the first time
	s.ProcessedPayloadsMap["do1"] = map[string]any{"do1": 0.0}
	s.ProcessedPayloadsMap["ch1_remark"] = map[string]any{"ch1_remark": 0}
	s.ProcessedPayloadsMap["ch2_remark"] = map[string]any{"ch2_remark": 27}
	s.ProcessedPayloadsMap["ink_lot"] = map[string]any{"ink_lot": "6L171CL"}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() {})

	// later batch: ink_lot changes (next lot) — first value is kept
	s.ProcessedPayloadsMap["ink_lot"] = map[string]any{"ink_lot": "7A000AA"}
	var got map[string]map[string]any
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d9999"), true, func() {
		got = deepCopyBuckets(s.ProcessedPayloadsMap)
	})

	want := map[string]any{"do1": 10.0, "ch1_remark": 6, "ch2_remark": 27, "ink_lot": "6L171CL"}
	for k, v := range want {
		if got[k][k] != v {
			t.Errorf("%s = %v, want %v", k, got[k][k], v)
		}
	}
}

// The operator changes the code of a held reject: the new code is posted,
// and a later 0 doesn't clear it.
func TestHeldRemarkChangeIsReflected(t *testing.T) {
	t.Setenv("CASE_PATCH_WAIT_SEC", "5")
	seedCache("d1010", "d9999")
	s := session.NewSession()
	s.ProcessedPayloadsMap["ch1_remark"] = map[string]any{"ch1_remark": 6}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() {})

	s.ProcessedPayloadsMap["ch1_remark"] = map[string]any{"ch1_remark": 27}
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d1010"), true, func() {})
	s.ProcessedPayloadsMap["ch1_remark"] = map[string]any{"ch1_remark": 0}
	var got any
	heldPatch(s, utils.NewSafeJsonPayloads(), msgs("d9999"), true, func() {
		got = s.ProcessedPayloadsMap["ch1_remark"]["ch1_remark"]
	})
	if got != 27 {
		t.Fatalf("ch1_remark = %v, want the changed code 27", got)
	}
}
