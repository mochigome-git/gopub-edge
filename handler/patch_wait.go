package handler

import (
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
	"gopub-edge/model"
)

// Wait for a full scan before posting a weight row (case 9 holdmcs and
// case 10 weightmcs).
//
// The upload fires on the batch where the MCS weight triggers go OFF. That
// batch is one scan of the fast MCS PLC; the slower PLCs (filling: do,
// remarks d26-d28, ink_lot / model_name registers) may not have sent their
// latest values yet, and the scale value can land a batch after its
// trigger. Posting right away gave rows with a missing do1 / chN_weighing
// or a remark that had not arrived yet.
//
// So when the upload condition is met the row is held: batches keep being
// processed as usual (remarks latch, do / strings update in the session)
// until every register that msp-edge has been sending (the carry-forward
// cache) has been received again, fresh, since the hold started, i.e. msp
// has gone round all of them once. Then the row is posted. A hold never
// lasts longer than CASE_PATCH_WAIT_SEC (default 5 s, a safety cap: it
// normally ends after one round of msp), and is posted at once
// if a weight trigger turns ON again (the next part has started).
// CASE_PATCH_WAIT_SEC=0 turns the hold off (post at once, old behaviour).
//
// Nothing read during the hold overwrites the row: the row is frozen when
// the upload becomes ready and the hold only fills fields that were still
// missing (mergeHeldBatch), so a reset after the part can't change it.
//
// While held, a channel whose weight was not captured while its trigger
// was ON takes its OWN weight register's value if it arrives non-zero now.
// Never another channel's, and the bucket is cleared at each upload, so it
// can't repeat the previous part's weight.

func patchWaitMax() time.Duration {
	v := strings.TrimSpace(os.Getenv("CASE_PATCH_WAIT_SEC"))
	if v == "" {
		return 5 * time.Second
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		return 5 * time.Second
	}
	return time.Duration(f * float64(time.Second))
}

// heldPatch drives the hold for one case. It must be called on every batch
// of that case, after the batch has been processed. ready is the case's
// shouldPatch result for this batch; post publishes the row.
func heldPatch(s *session.Session, p *utils.SafeJsonPayloads, messages []model.Message, ready bool, post func()) {
	now := time.Now()

	if !s.PatchHeld {
		if !ready {
			return
		}
		if patchWaitMax() <= 0 {
			post()
			return
		}
		s.PatchHeld = true
		s.PatchHeldSince = now
		s.PatchExpect = batchCache.liveKeys(now, carryMaxAge())
		s.PatchFresh = map[string]bool{}
		s.Mutex.Lock()
		s.PatchSnapshot = deepCopyBuckets(s.ProcessedPayloadsMap)
		s.Mutex.Unlock()
		log.Printf("[patch-wait] upload ready; waiting for %d register(s) to arrive again (max %s)",
			len(s.PatchExpect), patchWaitMax())
		// this batch's own fresh registers already count
	}

	for _, m := range messages {
		s.PatchFresh[strings.ToLower(m.Address)] = true
	}
	fillHeldWeights(s, p)
	mergeHeldBatch(s)

	missing := 0
	for k := range s.PatchExpect {
		if !s.PatchFresh[k] {
			missing++
		}
	}
	waited := now.Sub(s.PatchHeldSince)
	if missing > 0 && waited < patchWaitMax() {
		return
	}
	if missing > 0 {
		log.Printf("[patch-wait] posting after %s with %d register(s) still not re-sent", waited.Round(time.Millisecond), missing)
	} else if waited > 0 {
		log.Printf("[patch-wait] all registers re-sent after %s; posting", waited.Round(time.Millisecond))
	}
	releaseHeld(s)
	post()
}

// flushHeldIfNewPart posts a held row at once when a weight trigger reads 1
// (fresh) in this batch: the next part has started and must not mix into
// the held row. Call it at the top of the case, before any processing.
func flushHeldIfNewPart(s *session.Session, p *utils.SafeJsonPayloads, post func()) {
	if !s.PatchHeld {
		return
	}
	for _, env := range []string{"CASE_7_TRIGGER_WEIGHING_CH1", "CASE_7_TRIGGER_WEIGHING_CH2", "CASE_7_TRIGGER_WEIGHING_CH3"} {
		key := strings.ToLower(os.Getenv(env))
		if key == "" {
			continue
		}
		if v, ok := freshGet(p, key); ok && isOne(v) {
			log.Printf("[patch-wait] %s ON again; posting the held row now", key)
			releaseHeld(s)
			post()
			return
		}
	}
}

func releaseHeld(s *session.Session) {
	// post exactly what was frozen when the upload became ready, plus the
	// gaps filled while held (see mergeHeldBatch)
	if s.PatchSnapshot != nil {
		s.Mutex.Lock()
		for k, v := range s.PatchSnapshot {
			s.ProcessedPayloadsMap[k] = v
		}
		s.Mutex.Unlock()
	}
	s.PatchSnapshot = nil
	s.PatchHeld = false
	s.PatchExpect = nil
	s.PatchFresh = nil
}

// fillHeldWeights: see the comment at the top of this file.
func fillHeldWeights(s *session.Session, p *utils.SafeJsonPayloads) {
	s.Mutex.Lock()
	defer s.Mutex.Unlock()
	for _, ch := range []string{"ch1", "ch2", "ch3"} {
		bucketKey := "weight" + ch + "_"
		field := ch + "_weighing"
		reg := strings.ToLower(os.Getenv("HOLD_KEY_TRANSOFRMATION_" + bucketKey + field))
		if reg == "" {
			continue
		}
		bucket := s.ProcessedPayloadsMap[bucketKey]
		if bucket != nil {
			if _, ok := bucket[field].(float64); ok {
				continue // captured while the trigger was ON
			}
		}
		v, ok := freshGet(p, reg)
		if !ok {
			continue
		}
		f, isNum := v.(float64)
		if !isNum || f == 0 {
			continue
		}
		if bucket == nil {
			bucket = map[string]any{}
			s.ProcessedPayloadsMap[bucketKey] = bucket
		}
		bucket[field] = f
		log.Printf("[patch-wait] %s arrived after its trigger: %v", field, f)
	}
}

func deepCopyBuckets(src map[string]map[string]any) map[string]map[string]any {
	out := make(map[string]map[string]any, len(src))
	for k, b := range src {
		cp := make(map[string]any, len(b))
		for f, v := range b {
			cp[f] = v
		}
		out[k] = cp
	}
	return out
}

// mergeHeldBatch folds what this held batch put in the session into the
// snapshot taken when the upload became ready. It only FILLS GAPS: a field
// the snapshot already has is never overwritten, so values the PLC writes
// after the part is done (registers reset to 0, the next part's settings)
// can't replace this part's. The first value that arrives for a missing
// field is kept. Remarks/causes are the exception: the latest non-zero
// code wins, so a reject that arrives late or that the operator changes
// (e.g. 6 -> 27) while held is posted as the new code; a 0 never replaces
// or clears a held code.
func mergeHeldBatch(s *session.Session) {
	s.Mutex.Lock()
	defer s.Mutex.Unlock()
	if s.PatchSnapshot == nil {
		return
	}
	for k, cur := range s.ProcessedPayloadsMap {
		snap, ok := s.PatchSnapshot[k]
		if !ok {
			snap = map[string]any{}
			s.PatchSnapshot[k] = snap
		}
		for f, v := range cur {
			old, has := snap[f]
			switch {
			case !has || old == nil:
				snap[f] = v
			case isRemarkField(f) && v != nil && !isZeroCode(v):
				snap[f] = v // latest non-zero code wins (late or corrected)
			}
		}
	}
}

func isRemarkField(f string) bool {
	return strings.HasSuffix(f, "_remark") || strings.HasSuffix(f, "_cause")
}

func isZeroCode(v any) bool {
	n, ok := utils.RemarkToInt(v)
	return ok && n == 0
}
