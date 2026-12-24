package handler

import (
	"strings"
	"testing"
	"time"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

func setVacuumEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CASE_10_TRIGGER_UPLOAD", "m1160")
	t.Setenv("CASE_10_VACUUM_START", "d2903")
	t.Setenv("CASE_10_VACUUM_LEAVE_1min", "d2904")
	t.Setenv("CASE_10_VACUUM_LEAVE_2min", "d2905")
	t.Setenv("CASE_10_VACUUM_LEAVE_3min", "d2906")
}

// vacuumFeed runs batches through a carry-forward cache, as ProcessMQTTData
// does, 180 ms apart.
type vacuumFeed struct {
	s     *session.Session
	cache *registerCache
	now   time.Time
}

func newVacuumFeed() *vacuumFeed {
	return &vacuumFeed{s: session.NewSession(), cache: &registerCache{}, now: time.Now()}
}

func (f *vacuumFeed) batch(regs map[string]any) (map[string]any, []string) {
	f.now = f.now.Add(180 * time.Millisecond)
	p := utils.NewSafeJsonPayloads()
	for k, v := range regs {
		p.Set(k, v)
	}
	f.cache.fill(p, f.now, 10*time.Second)
	return collectVacuumCheck(f.s, p, f.now)
}

func fullVacuumBatch(trigger, leave1 float64) map[string]any {
	return map[string]any{"m1160": trigger, "d2903": 1.0, "d2904": leave1, "d2905": 236.0, "d2906": 353.0}
}

// The trigger stays ON for about 10 s: one request, not one per batch.
func TestVacuumSendsOncePerTrigger(t *testing.T) {
	setVacuumEnv(t)
	f := newVacuumFeed()
	f.batch(fullVacuumBatch(0, 100))

	for check, leave1 := range []float64{138, 134} {
		sent := 0
		for i := 0; i < 55; i++ {
			values, missing := f.batch(fullVacuumBatch(1, leave1))
			if len(missing) > 0 {
				t.Fatalf("check %d: missing %v", check, missing)
			}
			if values != nil {
				sent++
				if values["vacuum_leave_1min"] != leave1 || len(values) != 4 {
					t.Fatalf("check %d: sent %v", check, values)
				}
			}
		}
		if sent != 1 {
			t.Fatalf("check %d: %d requests, want 1", check, sent)
		}
		if values, _ := f.batch(fullVacuumBatch(0, leave1)); values != nil {
			t.Fatalf("check %d: request sent on trigger OFF", check)
		}
	}
}

// Trigger and values in different batches: wait, then send all four.
func TestVacuumWaitsForValuesInLaterBatches(t *testing.T) {
	setVacuumEnv(t)
	f := newVacuumFeed()
	f.batch(fullVacuumBatch(0, 100)) // previous check's values, now carried

	for i, regs := range []map[string]any{
		{"m1160": 1.0},
		{"d2903": 1.0, "d2904": 138.0},
		{"d2905": 236.0},
	} {
		if values, _ := f.batch(regs); values != nil {
			t.Fatalf("batch %d: sent early: %v", i, values)
		}
	}
	values, _ := f.batch(map[string]any{"d2906": 353.0})
	if len(values) != 4 || values["vacuum_leave_1min"] != 138.0 {
		t.Fatalf("got %v, want this check's four values", values)
	}
}

// A carried trigger, or a batch without it, is not a new check.
func TestVacuumCarriedTriggerDoesNotRepeat(t *testing.T) {
	setVacuumEnv(t)
	f := newVacuumFeed()
	if values, _ := f.batch(fullVacuumBatch(1, 138)); values == nil {
		t.Fatal("first check not sent")
	}
	regs := fullVacuumBatch(1, 138)
	delete(regs, "m1160")
	for i := 0; i < 70; i++ { // past the carry limit too
		if values, _ := f.batch(regs); values != nil {
			t.Fatalf("batch %d: sent again", i)
		}
	}
}

// A register that never arrives is reported once, by name; no request.
func TestVacuumReportsMissingRegister(t *testing.T) {
	setVacuumEnv(t)
	f := newVacuumFeed()
	regs := fullVacuumBatch(1, 138)
	delete(regs, "d2906")
	reports := 0
	for i := 0; i < 120; i++ {
		values, missing := f.batch(regs)
		if values != nil {
			t.Fatalf("incomplete request sent: %v", values)
		}
		if len(missing) > 0 {
			reports++
			if len(missing) != 1 || !strings.Contains(missing[0], "d2906") {
				t.Fatalf("missing = %v, want d2906", missing)
			}
		}
	}
	if reports != 1 {
		t.Fatalf("reported %d times, want 1", reports)
	}
}
