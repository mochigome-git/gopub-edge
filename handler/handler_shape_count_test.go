package handler

import (
	"testing"

	"gopub-edge/config"
)

func TestCountSkipsUnweighedChannel(t *testing.T) {
	// R号機 2026-12-17 08:42: only ch1 filled (reject), ch2/ch3 skipped.
	data := map[string]any{
		"ch1_remark": 2, "ch1_weighing": 67.02,
		"ch2_remark": 0, "ch3_remark": 0,
	}
	g, r, tot := countRemarks(data)
	if g != 0 || r != 1 || tot != 1 {
		t.Fatalf("got good=%d reject=%d total=%d, want 0/1/1", g, r, tot)
	}
}

func TestCountWeighedGoodChannels(t *testing.T) {
	data := map[string]any{
		"ch1_remark": 0, "ch1_weighing": 66.9,
		"ch2_remark": 0, "ch2_weighing": 67.1,
		"ch3_remark": 0, "ch3_weighing": 0.0,
	}
	g, r, tot := countRemarks(data)
	if g != 2 || r != 0 || tot != 2 {
		t.Fatalf("got good=%d reject=%d total=%d, want 2/0/2", g, r, tot)
	}
}

func TestCountRejectWithoutWeightStillCounts(t *testing.T) {
	data := map[string]any{
		"ch1_remark": 0, "ch1_weighing": 66.9,
		"ch2_remark": 5,
	}
	g, r, tot := countRemarks(data)
	if g != 1 || r != 1 || tot != 2 {
		t.Fatalf("got good=%d reject=%d total=%d, want 1/1/2", g, r, tot)
	}
}

func TestCountNoWeighingMachineUsesRemarks(t *testing.T) {
	data := map[string]any{"ch1_remark": 0, "ch2_remark": 0, "ch3_remark": 4}
	g, r, tot := countRemarks(data)
	if g != 2 || r != 1 || tot != 3 {
		t.Fatalf("got good=%d reject=%d total=%d, want 2/1/3", g, r, tot)
	}
}

func TestCountEmptyUploadOnWeighingMachine(t *testing.T) {
	// Y号機 2026-12-18 lot 49: upload with no weight on any channel and
	// remarks 0/0/0 was counted 3 good.
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH1", "m100")
	data := map[string]any{"ch1_remark": 0, "ch2_remark": 0, "ch3_remark": 0}
	g, r, tot := countRemarks(data)
	if g != 0 || r != 0 || tot != 0 {
		t.Fatalf("got good=%d reject=%d total=%d, want 0/0/0", g, r, tot)
	}
	env := buildReadingsEnvelope(data, config.AppConfig{})
	out, _ := env["output"].(map[string]any)
	if out["total_count"] != 0 || out["good_count"] != 0 {
		t.Fatalf("want explicit zero counts in output, got %v", out)
	}
}

func TestCountRejectOnlyOnWeighingMachine(t *testing.T) {
	t.Setenv("CASE_7_TRIGGER_WEIGHING_CH2", "m101")
	data := map[string]any{"ch1_remark": 0, "ch2_remark": 3, "ch3_remark": 0}
	g, r, tot := countRemarks(data)
	if g != 0 || r != 1 || tot != 1 {
		t.Fatalf("got good=%d reject=%d total=%d, want 0/1/1", g, r, tot)
	}
}
