package handler

import (
	"testing"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

func setChannelEnv(t *testing.T) {
	t.Setenv("CASE_4_TRIGGER_CH1", "y54a")
	t.Setenv("CASE_4_TRIGGER_CH3", "y562")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch1_ch1_do", "d2866")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch1_ch1_pica1", "d2800")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch3_ch3_do", "d2866")
	t.Setenv("HOLD_KEY_TRANSOFRMATION_ch3_ch3_pica1", "d2800")
}

func TestChannelLatestOnlyWhileTriggerOn(t *testing.T) {
	setChannelEnv(t)
	s := session.NewSession()

	// ch3 trigger ON, only carried in this batch (filling PLC scans slower)
	p := utils.NewSafeJsonPayloads()
	p.SetCarried("y562", float64(1))
	p.SetCarried("y54a", float64(0))
	p.Set("d2866", float64(56))
	p.Set("d2800", float64(-93))
	trackChannelLatest(s, p)

	// next batch: pica reads 0 — must not wipe the remembered value
	p2 := utils.NewSafeJsonPayloads()
	p2.Set("y562", float64(1))
	p2.Set("d2800", float64(0))
	trackChannelLatest(s, p2)

	// ch3 OFF; later values must not be recorded for ch3
	p3 := utils.NewSafeJsonPayloads()
	p3.Set("y562", float64(0))
	p3.Set("d2866", float64(99))
	trackChannelLatest(s, p3)

	// old snapshot got ch3_do: it wins
	s.ProcessedPayloadsMap["ch3_"] = map[string]any{"ch3_do": float64(41)}
	delete(s.ProcessedPayloadsMap, "ch1_")

	fillChannelsFromLatest(s)

	ch3 := s.ProcessedPayloadsMap["ch3_"]
	if ch3["ch3_do"] != float64(41) {
		t.Errorf("ch3_do = %v, want snapshot value 41", ch3["ch3_do"])
	}
	if ch3["ch3_pica1"] != float64(-93) {
		t.Errorf("ch3_pica1 = %v, want -93", ch3["ch3_pica1"])
	}
	if _, ok := s.ProcessedPayloadsMap["ch1_"]; ok {
		t.Errorf("ch1_ filled although its trigger was never ON: %v", s.ProcessedPayloadsMap["ch1_"])
	}
	if s.ChannelLatest != nil {
		t.Errorf("ChannelLatest not cleared after upload")
	}
}

func TestChannelLatestDisabled(t *testing.T) {
	setChannelEnv(t)
	t.Setenv("CASE_10_CH_LATEST_FALLBACK", "false")
	s := session.NewSession()
	p := utils.NewSafeJsonPayloads()
	p.Set("y562", float64(1))
	p.Set("d2800", float64(-93))
	trackChannelLatest(s, p)
	fillChannelsFromLatest(s)
	if len(s.ProcessedPayloadsMap["ch3_"]) != 0 {
		t.Errorf("fallback ran while disabled: %v", s.ProcessedPayloadsMap["ch3_"])
	}
}
