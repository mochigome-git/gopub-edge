package handler

import (
	"os"
	"strings"

	"gopub-edge/config"
	"gopub-edge/internal/utils"
)

// --------------------------------------------------------------------------
// Envelope shaping for the ps-dashboard `readings` table.
//
// The table shape (see ps-dashboard) is roughly:
//
//	{ tenant_id, device_id, machine_id, lot_id, entity_id, resolution, kind,
//	  created_at, metric_a, metric_b, metric_c,
//	  readings: {...}, output: {...}, status: {...}, limits: {...}, energy: {...} }
//
// gopub-edge doesn't know machine_id/lot_id/entity_id — those get resolved
// downstream (gokafka-raw / your reply engine, keyed off the MQTT topic or
// device registry). tenant_id and device_id, though, are static per edge
// deployment (set once via .env), so gopub-edge stamps those itself.
// --------------------------------------------------------------------------

// limitsKeys: SPC bounds -> limits JSONB.
var limitsKeys = map[string]bool{
	"lower_limit": true,
	"standard":    true,
	"upper_limit": true,
	"target":      true,
}

// outputKeys: actuator states, derived pass/fail classification, lot/model
// identity, and the good/reject/total tally -> output JSONB.
var outputKeys = map[string]bool{
	"do":           true,
	"ch1_remark":   true,
	"ch2_remark":   true,
	"ch3_remark":   true,
	"ch1_cause":    true,
	"ch2_cause":    true,
	"ch3_cause":    true,
	"ink_lot":      true,
	"model_name":   true,
	"good_count":   true,
	"reject_count": true,
	"total_count":  true,
}

// statusKeys: device/connectivity health -> status JSONB. Nothing in
// gopub-edge's current payloads maps here yet (that's more of an ESP32/HMI
// concept — rssi, uptime, net_mode) but the bucket is wired up structurally
// so it's a one-line addition here whenever a field needs it, and so every
// row keeps the same shape as other producers writing into this table.
var statusKeys = map[string]bool{
	"machine_state":     true,
	"machine_start":     true,
	"machine_stop":      true,
	"downtime_start":    true,
	"downtime_stop":     true,
	"state_changed_at":  true,
	"prev_state":        true,
	"prev_duration_sec": true,
	"run_duration_sec":  true,
	"reason":            true,
	"alarms":            true,
}

// Everything not in limitsKeys/outputKeys/statusKeys falls into readings by
// default (raw process values: ch1_fica1, ch1_tica1, ch{1,2,3}_weighing,
// vacuum, etc).

// shapeReadingsEnvelope buckets a flat merged payload into the
// readings/output/status/limits shape and stamps tenant_id/device_id at
// the top level. Empty buckets are omitted rather than sent as {} so a
// plain "patch" case (3/4/7/8) with no limits/remarks doesn't grow an
// empty limits/output key.
func shapeReadingsEnvelope(data map[string]any, cfg config.AppConfig) map[string]any {
	readings := map[string]any{}
	output := map[string]any{}
	status := map[string]any{}
	limitsOut := map[string]any{}

	for k, v := range data {
		switch {
		case limitsKeys[k]:
			limitsOut[k] = v
		case outputKeys[k]:
			output[k] = v
		case statusKeys[k]:
			status[k] = v
		default:
			readings[k] = v
		}
	}

	envelope := map[string]any{}
	if cfg.TenantID != "" {
		envelope["tenant_id"] = cfg.TenantID
	}
	if cfg.DeviceID != "" {
		envelope["device_id"] = cfg.DeviceID
	}
	if len(readings) > 0 {
		envelope["readings"] = readings
	}
	if len(output) > 0 {
		envelope["output"] = output
	}
	if len(status) > 0 {
		envelope["status"] = status
	}
	if len(limitsOut) > 0 {
		envelope["limits"] = limitsOut
	}
	return envelope
}

// countRemarks tallies good/reject/total across the three channels.
//
// A channel only counts if its remark key is present in data at all — a
// channel that never ran this cycle shouldn't be counted as either good or
// reject.
//
// On a machine that weighs (the row carries at least one chN_weighing),
// remark 0 alone does not make a filling: the PLC keeps d26-d28 at 0 for a
// channel that was skipped, so a part filled on ch1 only came out as
// total 3 / good 2. There a channel counts only if it was weighed (a
// non-zero chN_weighing) or carries a reject code; remark 0 without a
// weight is not counted. Machines with no weighing at all keep counting by
// remark alone.
//
// A weighing machine is also known by its config (machineWeighs), not only
// by the row: the upload can post a row with no weight at all (all three
// registers 0, so every chN_weighing was dropped) and remarks 0/0/0. Y号機
// 2026-12-18 posted four such rows in lot 49, each counted total 3 / good 3,
// so 19 real fills showed as 32. On a weighing machine that row now counts
// 0/0/0.
func countRemarks(data map[string]any) (good, reject, total int) {
	weighs := machineWeighs()
	for _, ch := range []string{"ch1", "ch2", "ch3"} {
		if v, ok := data[ch+"_weighing"]; ok && v != nil {
			weighs = true
		}
	}
	for _, ch := range []string{"ch1", "ch2", "ch3"} {
		v, ok := data[ch+"_remark"]
		if !ok || v == nil {
			continue
		}
		normal := isNormalRemark(v)
		if weighs && normal && !weighed(data[ch+"_weighing"]) {
			continue // skipped channel: no weight, no reject
		}
		total++
		if normal {
			good++
		} else {
			reject++
		}
	}
	return good, reject, total
}

// weighingTriggerEnvs: set on every machine that weighs its fills (the
// per-channel weight upload triggers, see processWeightTriggers).
var weighingTriggerEnvs = []string{
	"CASE_7_TRIGGER_WEIGHING_CH1",
	"CASE_7_TRIGGER_WEIGHING_CH2",
	"CASE_7_TRIGGER_WEIGHING_CH3",
}

// machineWeighs reports whether this edge unit is configured to weigh.
func machineWeighs() bool {
	for _, env := range weighingTriggerEnvs {
		if strings.TrimSpace(os.Getenv(env)) != "" {
			return true
		}
	}
	return false
}

// hasRemark reports whether data carries any chN_remark.
func hasRemark(data map[string]any) bool {
	for _, ch := range []string{"ch1", "ch2", "ch3"} {
		if v, ok := data[ch+"_remark"]; ok && v != nil {
			return true
		}
	}
	return false
}

// weighed: a weighing value that shows the channel really filled.
func weighed(v any) bool {
	f, ok := utils.RemarkToInt(v) // any numeric shape; only zero-ness matters
	if !ok {
		return false
	}
	if x, isF := v.(float64); isF {
		return x != 0
	}
	return f != 0
}

// isNormalRemark decides whether a single remark value counts as "good".
//
// utils.RemarkMapping (device/handler side) always writes a string from a
// fixed statusMap — "NORMAL" for the good case, or one of 16 fault labels
// ("OVERLOAD", "PUNCHING MISS/ NO BALL", "BUBBLE", "NO INK", etc.) for a
// reject. Any non-string, or any string other than "NORMAL", counts as reject.
func isNormalRemark(v any) bool {
	code, ok := utils.RemarkToInt(v) // export remarkToInt
	return ok && code == 0
}

// buildReadingsEnvelope is the single entry point every publish call site
// should use: it tallies good/reject/total from any remarks present, folds
// that into the flat data, then shapes the result into
// tenant_id/device_id/readings/output/status/limits.
func buildReadingsEnvelope(data map[string]any, cfg config.AppConfig) map[string]any {
	good, reject, total := countRemarks(data)
	// total 0 on a weighing machine is a real answer (an empty upload, no
	// fill): write the zeros so the row doesn't look uncounted.
	if total > 0 || (machineWeighs() && hasRemark(data)) {
		data["good_count"] = good
		data["reject_count"] = reject
		data["total_count"] = total
	}
	return shapeReadingsEnvelope(data, cfg)
}

// jobOutputKeys: the three fields InsertJobSummary parses directly out of
// the output jsonb column via output->>'total_output' etc.
var jobOutputKeys = map[string]bool{
	"total_output":  true,
	"good_output":   true,
	"reject_output": true,
}

// buildJobEnvelope shapes a completed job's flat merged data for
// analytics.job_summary. job_ref/started_at/ended_at are pulled out to
// top-level envelope fields (InsertJobSummary reads these directly off
// the message struct); everything else — total_output/good_output/
// reject_output, operator, product/ink identity, reject breakdown —
// folds into output.
func buildJobEnvelope(data map[string]any, cfg config.AppConfig) map[string]any {
	envelope := map[string]any{}
	if cfg.TenantID != "" {
		envelope["tenant_id"] = cfg.TenantID
	}
	if cfg.DeviceID != "" {
		envelope["device_id"] = cfg.DeviceID
	}
	envelope["kind"] = "job"

	output := map[string]any{}
	for k, v := range data {
		switch k {
		case "job_ref":
			envelope["job_ref"] = v
		case "started_at":
			envelope["started_at"] = v
		case "ended_at":
			envelope["ended_at"] = v
		default:
			output[k] = v
		}
	}
	if len(output) > 0 {
		envelope["output"] = output
	}
	return envelope
}

// buildLotEnvelope shapes a lot-creation request to match what
// gokafka-raw's ingest handler expects for kind=="lot": InsertLot reads
// the target machine off the envelope's top-level device_id field, not
// off output.machine_id, and not off cfg.DeviceID — that's this edge
// unit's own identity, unrelated to which machine the lot belongs to.
func buildLotEnvelope(data map[string]any, cfg config.AppConfig) map[string]any {
	envelope := map[string]any{}
	if cfg.TenantID != "" {
		envelope["tenant_id"] = cfg.TenantID
	}
	if machineID, ok := data["machine_id"]; ok {
		envelope["machine_id"] = machineID
	}
	envelope["kind"] = "lot"
	return envelope
}
