package handler

import (
	"fmt"
	"gopub-edge/config"
	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
	"gopub-edge/model"
	"log"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// CASE 9, HoldMCS; hold the data and wait for the MCS system trigger to
// collect data to patch. Multi-register string fields (ink_lot,
// model_name, product_code, filling_code, ink_name) are decoded via
// utils.ConvertAndStoreMultiStringRegisterFields and only make it into
// the patch if their registers actually held data this cycle —
// resolvePatchKeys drops any of case9PatchKeys that never got set
// (blank registers) instead of patching them in as "", and lets any
// extra field beyond the fixed list (e.g. a newly added multi-register
// field) ride along automatically without a code change here.
func handleHoldMCSCase(session *session.Session, jsonPayloads *utils.SafeJsonPayloads, messages []model.Message,
	cfg config.AppConfig, rMsgJSONChan <-chan string) {

	post := func() {
		var case9PatchKeys = []string{
			"ch1", "ch2", "ch3", "do", "weightch1_", "weightch2_", "weightch3_",
			"ink_lot", "model_name", "lower_limit", "standard", "upper_limit", "target",
			"ch1_remark", "ch2_remark", "ch3_remark",
			"ch1_cause", "ch2_cause", "ch3_cause",
		}

		keys := resolvePatchKeys(session, case9PatchKeys)
		// keep the input queue: batches queued behind this post (a remark,
		// the next part's trigger) must still be processed
		processPatchOpts(session, session.ProcessedPayloadsMap, keys, cfg, func() {
			session.Mutex.Lock()
			session.IsProcessing = false
			session.DoFrozen = false // resume tracking the latest do for the next fill
			session.Mutex.Unlock()
		}, rMsgJSONChan, nil, false)
	}
	// A row held for a full scan (patch_wait.go) goes out before the next
	// part's data can mix into it.
	flushHeldIfNewPart(session, jsonPayloads, post)

	// 1. Watch the filling triggers (d150/d450/d750). Reaching
	//    NUMBERofSTATE marks a fill in progress; FillArmed latches it so we
	//    can catch the end of that fill below.
	NUMBERofSTATE, err := strconv.ParseFloat(os.Getenv("CASE_6_TRIGGER_NUMBERofSTATE"), 64)
	if err != nil {
		fmt.Println("Error parsing NUMBERofSTATE:", err)
	} else {
		for _, channel := range []string{"ch1", "ch2", "ch3"} {
			triggerValue, ok := jsonPayloads.GetFloat64(os.Getenv("CASE_6_TRIGGER_" + channel))
			if ok && triggerValue == NUMBERofSTATE {
				session.Mutex.Lock()
				if session.ProcessedPayloadsMap[channel] == nil {
					session.ProcessedPayloadsMap[channel] = make(map[string]any)
				}
				session.ProcessedPayloadsMap[channel][channel+"_fill"] = 1
				session.FillArmed = true
				session.Mutex.Unlock()
			}
		}
	}

	// 2. Track the latest `do` (CASE_6_DO_*, e.g. do=d2870). Read the raw
	//    register here, BEFORE utils.ChangeName renames it away, and keep 0
	//    as a valid value. While DoFrozen (fill ended, waiting for upload)
	//    live values are ignored so the held one is what gets sent.
	liveDo := readHoldMCSDo(jsonPayloads)

	utils.ChangeName(jsonPayloads)
	utils.ConvertAndStoreMultiStringRegisterFields(jsonPayloads)
	utils.RemarkMapping(jsonPayloads, session, uploadActive(session, jsonPayloads))
	utils.StoreFlattenedPayloadToSession(jsonPayloads, session)

	ch1, ok1 := jsonPayloads.GetFloat64(os.Getenv("CASE_6_TRIGGER_ch1"))
	ch2, ok2 := jsonPayloads.GetFloat64(os.Getenv("CASE_6_TRIGGER_ch2"))
	ch3, ok3 := jsonPayloads.GetFloat64(os.Getenv("CASE_6_TRIGGER_ch3"))
	session.AllSuccessZero = ok1 && ok2 && ok3 && ch1 == 0 && ch2 == 0 && ch3 == 0

	session.Mutex.Lock()
	if len(liveDo) > 0 && !session.DoFrozen {
		session.HeldDo = liveDo
	}

	// Fill ended: freeze the last `do` until the upload fires.
	if session.AllSuccessZero && session.FillArmed {
		session.FillArmed = false
		session.DoFrozen = true
		if len(session.HeldDo) > 0 {
			log.Printf("[holdmcs] fill ended; holding do=%v until upload\n", session.HeldDo)
		} else {
			log.Println("[holdmcs] fill ended but no do (CASE_6_DO_*) seen yet; upload will go without it")
		}
	}

	// holdmcs owns the "do" bucket: StoreFlattenedPayloadToSession above
	// writes the live renamed value there on every message, so put the
	// held value back (or remove the live one if nothing is held).
	if len(session.HeldDo) > 0 {
		held := make(map[string]any, len(session.HeldDo))
		for k, v := range session.HeldDo {
			held[k] = v
		}
		session.ProcessedPayloadsMap["do"] = held
	} else {
		delete(session.ProcessedPayloadsMap, "do")
	}
	session.Mutex.Unlock()

	// 3. Same as weightmcs: the MCS upload trigger (CASE_7_TRIGGER_WEIGHING_*)
	//    alone decides when to fire.
	processWeightTriggers(session, jsonPayloads, messages)
	heldPatch(session, jsonPayloads, messages, shouldPatch("case9", true, session), post)
}

// readHoldMCSDo returns {newKey: value} for every CASE_6_DO_<newKey>=<reg>
// whose raw register is in this payload. Unlike Hold_changeName_generic it
// keeps 0, since a 0 do reading is real data.
func readHoldMCSDo(jsonPayloads *utils.SafeJsonPayloads) map[string]any {
	out := map[string]any{}
	for newKey, reg := range utils.GetKeyTransformationsFromEnv("CASE_6_DO_") {
		if v, ok := jsonPayloads.Get(strings.ToLower(reg)); ok && v != nil {
			out[newKey] = v
		}
	}
	return out
}

// CASE10, WeightMCS; hold the data and wait until the weighing scale
// trigger fires to collect data to patch. Same patch-key resolution as
// case9: utils.ConvertAndStoreMultiStringRegisterFields decodes
// ink_lot/model_name/product_code/filling_code/ink_name, and
// resolvePatchKeys only includes a case10PatchKeys entry if it actually
// got set this cycle (skips blank-register fields instead of patching
// them in as ""), while still picking up any field outside the fixed
// list automatically.
func handleWeightMCSCase(session *session.Session, jsonPayloads *utils.SafeJsonPayloads, messages []model.Message,
	cfg config.AppConfig, rMsgJSONChan <-chan string) {

	post := func() {
		fillChannelsFromLatest(session)

		var case10PatchKeys = []string{
			"ch1_", "ch2_", "ch3_", "vacuum", "weightch1_", "weightch2_", "weightch3_",
			"counterch_", "ink_lot", "model_name", "lower_limit", "standard", "upper_limit", "target",
			"ch1_remark", "ch2_remark", "ch3_remark",
			"ch1_cause", "ch2_cause", "ch3_cause",
		}

		keys := resolvePatchKeys(session, case10PatchKeys)
		// keep the input queue: batches queued behind this post (a remark,
		// the next part's trigger) must still be processed
		processPatchOpts(session, session.ProcessedPayloadsMap, keys, cfg,
			func() { session.IsProcessing = false }, rMsgJSONChan, nil, false)
	}
	// A row held for a full scan (patch_wait.go) goes out before the next
	// part's data can mix into it.
	flushHeldIfNewPart(session, jsonPayloads, post)

	// Process to handling counter when ch1 started
	processChannelTrigger("CASE_4_TRIGGER_CH1", "counterch_", jsonPayloads, messages, session)

	// Process triggers for each channel
	// Handle different types (string and float64) of CH1_TRIGGER, CH2_TRIGGER, CH3_TRIGGER.
	for _, channel := range []string{"ch1_", "ch2_", "ch3_"} {
		processChannelTrigger("CASE_4_TRIGGER_"+strings.ToUpper(channel[:3]), channel, jsonPayloads, messages, session)
	}

	// Process Vacuum Trigger
	vacuumTrigger, _ := freshGet(jsonPayloads, os.Getenv("CASE_4_VACUUM_reach_20pa"))
	if vacuumTrigger != nil {
		processAndPrintforVacuum("vacuum", jsonPayloads, messages, session)
	}

	// Remember per-channel values (do, pica1, ...) on every batch where the
	// channel trigger is ON, carried or fresh; see case_mcs_channel_latest.go.
	trackChannelLatest(session, jsonPayloads)

	utils.ChangeName(jsonPayloads)
	utils.ConvertAndStoreMultiStringRegisterFields(jsonPayloads)
	utils.RemarkMapping(jsonPayloads, session, uploadActive(session, jsonPayloads))
	utils.StoreFlattenedPayloadToSession(jsonPayloads, session)

	// Process CH1, CH2, CH3 Weight Triggers
	// Check if all weight triggers (CH1, CH2, CH3) are inactive, but were previously active

	processWeightTriggers(session, jsonPayloads, messages)
	heldPatch(session, jsonPayloads, messages, shouldPatch("case10", true, session), post)
}

// resolvePatchKeys filters fixedKeys down to only those present in
// session.ProcessedPayloadsMap, then appends any key present in the map
// that isn't in fixedKeys at all. This is what keeps a blank-register
// field (e.g. ink_lot when its PLC registers haven't been written yet)
// from being force-included in a patch as an empty string, while still
// letting new fields show up without editing the caller's fixed list.
var rawRegisterKeyPattern = regexp.MustCompile(`^[dwmy][0-9a-fA-F]+$`)

func isRawRegisterKey(key string) bool {
	return rawRegisterKeyPattern.MatchString(key)
}

func resolvePatchKeys(session *session.Session, fixedKeys []string) []string {
	session.Mutex.Lock()
	defer session.Mutex.Unlock()

	inFixedList := make(map[string]bool, len(fixedKeys))
	keys := make([]string, 0, len(session.ProcessedPayloadsMap))

	for _, k := range fixedKeys {
		inFixedList[k] = true
		if _, ok := session.ProcessedPayloadsMap[k]; ok {
			keys = append(keys, k)
		}
	}

	for k := range session.ProcessedPayloadsMap {
		if inFixedList[k] || isRawRegisterKey(k) {
			continue
		}
		keys = append(keys, k)
	}

	return keys
}

// Procees to assigning the common logic to a function and then call that function inside each case
// Handle the common logic for case string and float64;
func processAndPrint(session *session.Session, key string, jsonPayloads *utils.SafeJsonPayloads, messages []model.Message, prevWeightValue *float64) {
	session.Mutex.Lock()
	defer session.Mutex.Unlock()

	processed := utils.ProcessTriggerGeneric(jsonPayloads, messages, func(payload *utils.SafeJsonPayloads) map[string]any {
		// session.Prev is the zero-reading fallback for Hold_changeName_generic,
		// and it is shared by every bucket. It must only ever hold THIS
		// bucket's earlier values from the same cycle: when the bucket does
		// not exist yet (first trigger after an upload deleted it), clear it.
		// Leaving it as it was let a register the PLC cleared to 0 pick up
		// whatever bucket set Prev last, e.g. the previous fill's
		// ch1_weighing landing on the next ch2 fill.
		if old, exists := session.ProcessedPayloadsMap[key]; exists {
			session.Prev = utils.DeepCopyMap(old)
		} else {
			session.Prev = nil
		}

		updatedMap := utils.Hold_changeName_generic(payload, "HOLD_KEY_TRANSOFRMATION_"+key, session)

		keysToCheck := []string{"ch3_weighing", "ch1_weighing", "ch2_weighing"}
		compareAndUpdateNestedMap(session.ProcessedPayloadsMap, key, updatedMap, keysToCheck, prevWeightValue)

		return updatedMap
	})

	//fmt.Println(session.ProcessedPayloadsMap)
	if processed != nil {
		session.ProcessedPayloadsMap[key] = processed
	}
}

// Helper function to process the trigger for each channel;
// for CASE 4 & CASE 7  & CASE 10
func processChannelTrigger(triggerEnvVar, prefix string, jsonPayloads *utils.SafeJsonPayloads,
	messages []model.Message, session *session.Session) {

	TRIGGER, ok := freshGet(jsonPayloads, os.Getenv(triggerEnvVar))
	if !ok {
		// fmt.Printf("Trigger key %s not found", os.Getenv(triggerEnvVar))
		return
	}
	switch v := TRIGGER.(type) {
	case string:
		if v == "1" {
			processAndPrint(session, prefix, jsonPayloads, messages, nil)
		}
	case float64:
		if v == 1 {
			processAndPrint(session, prefix, jsonPayloads, messages, nil)
		}
	}
}

// Helper function for assigning the common logic
// to a function and then call that function inside each case
// Handle the common logic for case if not nil;
// for CASE 4 & CASE 7 $ CASE 9 & CASE 10.
func processAndPrintforVacuum(key string, jsonPayloads *utils.SafeJsonPayloads, messages []model.Message, session *session.Session) {
	session.ProcessedPayloadsMap[key] = utils.ProcessTriggerGeneric(jsonPayloads, messages,
		func(payload *utils.SafeJsonPayloads) map[string]any {
			session.Prev = session.ProcessedPayloadsMap[key]
			return utils.Hold_changeName_generic(payload, "CASE_4_VACUUM_", session)
		})
}

// Process for weight triggers (CH1, CH2, CH3); for CASE 7 & CASE 8 & CASE 9 & CASE 10
func processWeightTriggers(session *session.Session, jsonPayloads *utils.SafeJsonPayloads, messages []model.Message) {
	var wg sync.WaitGroup

	// A helper function to process each weight trigger concurrently
	processWeightTrigger := func(channel string, triggerKey string, weightTrigger *bool,
		prevWeightTrigger *bool, prevWeightValue *float64) {

		defer wg.Done()

		triggerValue, ok := jsonPayloads.GetDC(os.Getenv(triggerKey))
		if ok && jsonPayloads.IsCarried(os.Getenv(triggerKey)) {
			ok = false // level trigger: only a value received in this batch
		}
		//	fmt.Println(triggerKey, ":", triggerValue)
		if !ok {
			// fmt.Printf("Trigger key %s not found\n", os.Getenv(triggerKey))
			return
		}

		isTriggered := false
		switch v := triggerValue.(type) {
		case string:
			isTriggered = (v == "1")
		case float64:
			isTriggered = (v == 1)
		default:
			fmt.Printf("Unexpected type for trigger value: %T\n", v)
			return
		}

		if isTriggered {
			processAndPrint(session, channel, jsonPayloads, messages, prevWeightValue)
			*weightTrigger = true
			*prevWeightTrigger = true
		} else {
			*weightTrigger = false
		}
	}

	// Add three goroutines to the WaitGroup
	wg.Add(3)

	// Run each trigger processing in its own goroutine
	go processWeightTrigger("weightch1_", "CASE_7_TRIGGER_WEIGHING_CH1", &session.WeightTriggerCh1, &session.PrevWeightTriggerCh1, session.PrevWeightValueCh1)
	go processWeightTrigger("weightch2_", "CASE_7_TRIGGER_WEIGHING_CH2", &session.WeightTriggerCh2, &session.PrevWeightTriggerCh2, session.PrevWeightValueCh2)
	go processWeightTrigger("weightch3_", "CASE_7_TRIGGER_WEIGHING_CH3", &session.WeightTriggerCh3, &session.PrevWeightTriggerCh3, session.PrevWeightValueCh3)

	// Wait for all goroutines to finish
	wg.Wait()
}

// uploadActive reports whether the part's weight upload has started and
// its row is not posted yet: a weighing trigger (CASE_7_TRIGGER_WEIGHING_*)
// reads 1 in this batch (fresh), one was ON since the last post, or the row
// is held (patch_wait.go). The PLC ladder clears the remarks when the upload
// is pressed, so from here on a 0 must not replace the stored remark (see
// utils.RemarkMapping). Call it before processWeightTriggers.
func uploadActive(s *session.Session, p *utils.SafeJsonPayloads) bool {
	if s.PatchHeld || s.PrevWeightTriggerCh1 || s.PrevWeightTriggerCh2 || s.PrevWeightTriggerCh3 {
		return true
	}
	for _, env := range []string{"CASE_7_TRIGGER_WEIGHING_CH1", "CASE_7_TRIGGER_WEIGHING_CH2", "CASE_7_TRIGGER_WEIGHING_CH3"} {
		key := strings.ToLower(os.Getenv(env))
		if key == "" {
			continue
		}
		if v, ok := freshGet(p, key); ok && isOne(v) {
			return true
		}
	}
	return false
}
