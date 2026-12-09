package handler

import (
	"testing"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

func TestChannelLatestFillsMissedTrigger(t *testing.T) {
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch3_ch3_pica1", "d2800")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch3_ch3_do", "d2870")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch1_ch1_do", "d2871")

	s := session.NewSession()

	p := utils.NewSafeJsonPayloads()
	p.Set("d2800", float64(-93))
	p.Set("d2870", float64(56))
	p.Set("d2871", float64(0)) // 0 is not remembered
	trackChannelLatest(s, p)

	p2 := utils.NewSafeJsonPayloads()
	p2.Set("d2800", float64(0)) // later 0 does not wipe it
	trackChannelLatest(s, p2)

	// trigger snapshot got ch3_do at fill time: it must win
	s.ProcessedPayloadsMap["ch3_"] = map[string]any{"ch3_do": float64(41)}
	delete(s.ProcessedPayloadsMap, "ch1_")

	fillChannelsFromLatest(s)

	ch3 := s.ProcessedPayloadsMap["ch3_"]
	if ch3["ch3_do"] != float64(41) {
		t.Errorf("ch3_do = %v, want trigger value 41", ch3["ch3_do"])
	}
	if ch3["ch3_pica1"] != float64(-93) {
		t.Errorf("ch3_pica1 = %v, want -93", ch3["ch3_pica1"])
	}
	if _, ok := s.ProcessedPayloadsMap["ch1_"]; ok {
		t.Errorf("ch1_ bucket created with no non-zero value")
	}
	if s.ChannelLatest != nil {
		t.Errorf("ChannelLatest not cleared after upload")
	}
}

func TestChannelLatestDisabled(t *testing.T) {
	t.Setenv("CASE_10_CH_LATEST_FALLBACK", "false")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch3_ch3_pica1", "d2800")
	s := session.NewSession()
	p := utils.NewSafeJsonPayloads()
	p.Set("d2800", float64(-93))
	trackChannelLatest(s, p)
	fillChannelsFromLatest(s)
	if len(s.ProcessedPayloadsMap["ch3_"]) != 0 {
		t.Errorf("fallback ran while disabled: %v", s.ProcessedPayloadsMap["ch3_"])
	}
}
