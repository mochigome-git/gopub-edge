package handler

import (
	"testing"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

func TestUploadActive(t *testing.T) {
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH1", "M100")
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH2", "M101")
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH3", "M102")
	s := session.NewSession()

	p := utils.NewSafeJsonPayloads()
	p.Set("m100", 0.0)
	if uploadActive(s, p) {
		t.Fatal("active with every trigger OFF")
	}

	p.SetCarried("m101", 1.0)
	if uploadActive(s, p) {
		t.Fatal("a carried trigger started the upload")
	}

	p.Set("m102", 1.0)
	if !uploadActive(s, p) {
		t.Fatal("fresh trigger ON not seen")
	}

	q := utils.NewSafeJsonPayloads()
	s.PrevWeightTriggerCh2 = true // ON earlier, row not posted yet
	if !uploadActive(s, q) {
		t.Fatal("not active between trigger ON and the post")
	}
	s.PrevWeightTriggerCh2 = false
	s.PatchHeld = true
	if !uploadActive(s, q) {
		t.Fatal("not active while the row is held")
	}
}
