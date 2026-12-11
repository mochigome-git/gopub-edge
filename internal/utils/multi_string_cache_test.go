package utils

import "testing"

// ink_lot "6L171CL" over 4 registers (2 chars each, byte-swapped).
func setInkLotEnv(t *testing.T) {
	t.Setenv("CASE_10_STR_INK_LOT_RE0", "d900")
	t.Setenv("CASE_10_STR_INK_LOT_RE1", "d901")
	t.Setenv("CASE_10_STR_INK_LOT_RE2", "d902")
	t.Setenv("CASE_10_STR_INK_LOT_RE3", "d903")
}

func inkLotBatch(regs map[string]string) string {
	p := NewSafeJsonPayloads()
	for k, v := range regs {
		p.Set(k, v)
	}
	ConvertAndStoreMultiStringRegisterFields(p)
	v, _ := p.GetString("ink_lot")
	return v
}

func TestPartialStringKeepsLastComplete(t *testing.T) {
	setInkLotEnv(t)
	lastCompleteStrings = &completeStringCache{vals: map[string]string{}}

	full := map[string]string{"d900": "L6", "d901": "71", "d902": "C1", "d903": "L"}
	if got := inkLotBatch(full); got != "6L171CL" {
		t.Fatalf("full batch = %q, want 6L171CL", got)
	}

	// d902 missing from this batch: must not become "6L17L"
	partial := map[string]string{"d900": "L6", "d901": "71", "d903": "L"}
	if got := inkLotBatch(partial); got != "6L171CL" {
		t.Fatalf("partial batch = %q, want last complete 6L171CL", got)
	}

	// a new complete value replaces it
	next := map[string]string{"d900": "L6", "d901": "71", "d902": "C1", "d903": "M"}
	if got := inkLotBatch(next); got != "6L171CM" {
		t.Fatalf("new full batch = %q, want 6L171CM", got)
	}
}

func TestPartialStringBeforeAnyComplete(t *testing.T) {
	setInkLotEnv(t)
	lastCompleteStrings = &completeStringCache{vals: map[string]string{}}

	if got := inkLotBatch(map[string]string{"d900": "L6", "d901": "71"}); got != "6L17" {
		t.Fatalf("partial with nothing cached = %q, want the partial decode 6L17", got)
	}
}
