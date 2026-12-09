package handler

import (
	"testing"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

// A machine that fills ch1, then ch2, then ch1... The PLC clears the idle
// channel's weighing register to 0. The 0 must not be replaced by the
// previous fill's value of that channel.
func TestWeighingZeroDoesNotPickUpPreviousUpload(t *testing.T) {
	t.Setenv("HOLD_KEY_TRANSOFRMATION_weightch1_ch1_weighing", "d100")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_weightch2_ch2_weighing", "d200")

	s := session.NewSession()
	batch := func(ch1, ch2 float64) *utils.SafeJsonPayloads {
		p := utils.NewSafeJsonPayloads()
		p.Set("d100", ch1)
		p.Set("d200", ch2)
		return p
	}
	upload := func() {
		delete(s.ProcessedPayloadsMap, "weightch1_")
		delete(s.ProcessedPayloadsMap, "weightch2_")
		resetWeightTriggers(s)
	}

	// Upload 1: ch1 fill. The upload trigger stays ON for two batches, and
	// weightch1_ is processed last, so session.Prev ends up holding its copy.
	for i := 0; i < 2; i++ {
		processAndPrint(s, "weightch2_", batch(41.4, 0), nil, s.PrevWeightValueCh2)
		processAndPrint(s, "weightch1_", batch(41.4, 0), nil, s.PrevWeightValueCh1)
	}
	if got := s.ProcessedPayloadsMap["weightch1_"]["ch1_weighing"]; got != 41.4 {
		t.Fatalf("upload 1 ch1_weighing = %v, want 41.4", got)
	}
	upload()

	// Upload 2: ch2 fill, ch1 cleared to 0 by the PLC.
	processAndPrint(s, "weightch1_", batch(0, 41.36), nil, s.PrevWeightValueCh1)
	processAndPrint(s, "weightch2_", batch(0, 41.36), nil, s.PrevWeightValueCh2)

	if got, ok := s.ProcessedPayloadsMap["weightch1_"]["ch1_weighing"]; ok {
		t.Fatalf("upload 2 ch1_weighing = %v, want absent (PLC cleared it)", got)
	}
	if got := s.ProcessedPayloadsMap["weightch2_"]["ch2_weighing"]; got != 41.36 {
		t.Fatalf("upload 2 ch2_weighing = %v, want 41.36", got)
	}
}

// Within one upload, a value already captured is still kept when a later
// batch of the same upload reads 0 (the purpose of the Prev fallback).
func TestWeighingZeroKeepsValueWithinSameUpload(t *testing.T) {
	t.Setenv("HOLD_KEY_TRANSOFRMATION_weightch1_ch1_weighing", "d100")

	s := session.NewSession()
	delete(s.ProcessedPayloadsMap, "weightch1_")

	p := utils.NewSafeJsonPayloads()
	p.Set("d100", 41.4)
	processAndPrint(s, "weightch1_", p, nil, s.PrevWeightValueCh1)

	p2 := utils.NewSafeJsonPayloads()
	p2.Set("d100", 0.0)
	processAndPrint(s, "weightch1_", p2, nil, s.PrevWeightValueCh1)

	if got := s.ProcessedPayloadsMap["weightch1_"]["ch1_weighing"]; got != 41.4 {
		t.Fatalf("ch1_weighing = %v, want 41.4 kept within the same upload", got)
	}
}
