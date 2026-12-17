package handler

import "testing"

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
