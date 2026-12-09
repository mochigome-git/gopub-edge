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
// All three channels read the SAME registers (e.g. ch1_do, ch2_do and
// ch3_do are all d2866); only the channel trigger (CASE_4_TRIGGER_CHn,
// e.g. y54a/y54e/y562) says which channel a reading belongs to. The
// ch1_/ch2_/ch3_ buckets were only filled when that trigger read 1 in a
// batch where it was freshly received. Batches are cut on the MCS PLC's
// anchor (d1010), which scans much faster than the filling PLC, so most
// batches hold only a carried copy of y54a and were skipped. A 0 reading
// was dropped too. The result was do/pica1 in about 1 of 100 rows.
//
// trackChannelLatest looks at every batch: while a channel's trigger reads
// 1 (fresh or carried), it remembers the latest non-zero value of each of
// that channel's fields. fillChannelsFromLatest runs just before the
// upload patch and fills any field the old snapshot did not get; a value
// the snapshot did get still wins. The memory is cleared after each upload
// so a row only carries values from its own cycle. Values are never copied
// to a channel whose trigger was not ON.
//
// It also logs each channel trigger's ON/OFF edge with what it captured,
// so a trigger that never turns ON is visible in the logs.
//
// CASE_10_CH_LATEST_FALLBACK=false turns this off (old behaviour).

var mcsChannelPrefixes = []string{"ch1_", "ch2_", "ch3_"}

func channelLatestFallbackEnabled() bool {
	return !strings.EqualFold(strings.TrimSpace(os.Getenv("CASE_10_CH_LATEST_FALLBACK")), "false")
}

// trackChannelLatest must run before utils.ChangeName, which can rename a
// raw register away.
func trackChannelLatest(s *session.Session, p *utils.SafeJsonPayloads) {
	if !channelLatestFallbackEnabled() {
		return
	}
	s.Mutex.Lock()
	defer s.Mutex.Unlock()
	for _, ch := range mcsChannelPrefixes {
		name := strings.TrimSuffix(ch, "_")
		trigKey := strings.ToLower(os.Getenv("CASE_4_TRIGGER_" + strings.ToUpper(name)))
		if trigKey == "" {
			continue
		}
		tv, ok := p.Get(trigKey)
		if !ok {
			continue // trigger unknown this batch: keep the last edge state
		}
		on := isOne(tv)

		if s.ChannelOn == nil {
			s.ChannelOn = make(map[string]bool)
		}
		was := s.ChannelOn[ch]
		s.ChannelOn[ch] = on
		if on && !was {
			log.Printf("[weightmcs] %s trigger %s ON", name, trigKey)
		}
		if !on {
			if was {
				log.Printf("[weightmcs] %s trigger %s OFF; captured %v", name, trigKey, s.ChannelLatest[ch])
			}
			continue
		}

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

func isOne(v any) bool {
	switch t := v.(type) {
	case float64:
		return t == 1
	case string:
		return t == "1"
	case bool:
		return t
	}
	return false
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
			log.Printf("[weightmcs] %s trigger snapshot missing %v; using latest value seen while the trigger was ON", strings.TrimSuffix(ch, "_"), filled)
		}
	}
	s.ChannelLatest = nil
}
