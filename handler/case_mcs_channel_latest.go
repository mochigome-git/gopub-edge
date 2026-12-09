package handler

import (
	"log"
	"os"
	"strings"

	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

// Per-channel process values (ch1_do, ch3_pica1, ...) for weightmcs.
//
// The ch1_/ch2_/ch3_ buckets (HOLD_KEY_TRANSOFRMATION_chN_*) are only
// filled while CASE_4_TRIGGER_CHn reads exactly 1 in a freshly received
// batch. msp-edge reads every device one by one, so a trigger bit that is
// ON only briefly is usually read as 0, and the bucket stays empty for the
// whole cycle. Hold_changeName_generic also drops a 0 reading. The result
// was do/pica1 in about 1 of 100 rows while the registers themselves
// arrived fine (do1, read from the same register outside the trigger, is
// in every row).
//
// trackChannelLatest remembers the latest non-zero value of every
// HOLD_KEY_TRANSOFRMATION_chN_* register on every message, trigger or not.
// fillChannelsFromLatest runs just before the upload patch and fills any
// field the trigger snapshot did not get. A value captured at the trigger
// always wins. The memory is cleared after each upload so a row only
// carries values seen during its own cycle.
//
// CASE_10_CH_LATEST_FALLBACK=false turns this off (old behaviour).

var mcsChannelPrefixes = []string{"ch1_", "ch2_", "ch3_"}

func channelLatestFallbackEnabled() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv("CASE_10_CH_LATEST_FALLBACK")), "false")
}

// trackChannelLatest must run before utils.ChangeName, which can rename a
// raw register away (e.g. KEY_TRANSFORMATION_do1=d2870).
func trackChannelLatest(s *session.Session, p *utils.SafeJsonPayloads) {
	if !channelLatestFallbackEnabled() {
		return
	}
	s.Mutex.Lock()
	defer s.Mutex.Unlock()
	for _, ch := range mcsChannelPrefixes {
		for newKey, reg := range utils.GetKeyTransformationsFromEnv("HOLD_KEY_TRANSOFRMATION_" + ch) {
			v, ok := p.Get(strings.ToLower(reg))
			if !ok {
				continue
			}
			f, isNum := v.(float64)
			if !isNum || f == 0 {
				continue
			}
			if s.ChannelLatest == nil {
				s.ChannelLatest = make(map[string]map[string]any)
			}
			if s.ChannelLatest[ch] == nil {
				s.ChannelLatest[ch] = make(map[string]any)
			}
			s.ChannelLatest[ch][newKey] = f
		}
	}
}

// fillChannelsFromLatest fills missing chN_ fields from ChannelLatest and
// then clears it. Call it once, right before the upload patch.
func fillChannelsFromLatest(s *session.Session) {
	if !channelLatestFallbackEnabled() {
		return
	}
	s.Mutex.Lock()
	defer s.Mutex.Unlock()
	for _, ch := range mcsChannelPrefixes {
		latest := s.ChannelLatest[ch]
		if len(latest) == 0 {
			continue
		}
		bucket := s.ProcessedPayloadsMap[ch]
		if bucket == nil {
			bucket = make(map[string]any, len(latest))
			s.ProcessedPayloadsMap[ch] = bucket
		}
		var filled []string
		for k, v := range latest {
			if cur, ok := bucket[k]; ok && cur != nil {
				continue
			}
			bucket[k] = v
			filled = append(filled, k)
		}
		if len(filled) > 0 {
			log.Printf("[weightmcs] %s trigger snapshot missing %v; using latest value seen this cycle", strings.TrimSuffix(ch, "_"), filled)
		}
	}
	s.ChannelLatest = nil
}
