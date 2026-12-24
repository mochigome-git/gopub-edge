package handler

import (
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"gopub-edge/config"
	"gopub-edge/internal/app"
	"gopub-edge/internal/session"
	"gopub-edge/internal/utils"
)

// CASE 10, Vacuum: one request to vacuum-engine per vacuum check.
//
// The check starts when CASE_10_TRIGGER_UPLOAD goes from OFF to ON. The PLC
// keeps the bit ON for many batches, so acting on the level sent the same
// check again on every batch (Machine W 2026-12-24: 53 rows in 10 s). The
// copies also entered the history vacuum-engine judges against, which turned
// a normal reading into "Outlier".
//
// The trigger and the four values can land in different batches, so the
// request waits until every value has been received since the trigger. Only
// values received in a batch count, never carried ones: a carried value may
// still belong to the previous check.

// vacuumValueEnvs: request field -> env var naming its register.
var vacuumValueEnvs = []struct{ field, env string }{
	{"vacuum_start", "CASE_10_VACUUM_START"},
	{"vacuum_leave_1min", "CASE_10_VACUUM_LEAVE_1min"},
	{"vacuum_leave_2min", "CASE_10_VACUUM_LEAVE_2min"},
	{"vacuum_leave_3min", "CASE_10_VACUUM_LEAVE_3min"},
}

// vacuumCollectMax is how long to wait for the four values after the trigger.
const vacuumCollectMax = 10 * time.Second

func handleVacuumCase(session *session.Session, jsonPayloads *utils.SafeJsonPayloads,
	cfg config.AppConfig, rMsgJSONChan <-chan string, plcApp *app.Application) {

	values, missing := collectVacuumCheck(session, jsonPayloads, time.Now())
	if len(missing) > 0 {
		log.Printf("[vacuum] ⚠ no request sent: %s not received within %v of the trigger",
			strings.Join(missing, ", "), vacuumCollectMax)
		writePLCDone(cfg, plcApp)
		return
	}
	if values == nil {
		return
	}

	const mapName = "healthcheck"
	session.Mutex.Lock()
	session.ProcessedPayloadsMap[mapName] = values
	session.Mutex.Unlock()

	// Keep the queue: a dropped batch could be the one where the trigger
	// goes OFF, and the next check would then be missed.
	processPatchOpts(session, session.ProcessedPayloadsMap, []string{mapName}, cfg, nil, rMsgJSONChan, plcApp, false)
}

// collectVacuumCheck processes one batch. It returns the four values once per
// check, on the batch that completes them, or the missing registers when the
// wait is over. Otherwise both are nil.
func collectVacuumCheck(s *session.Session, p *utils.SafeJsonPayloads, now time.Time) (values map[string]any, missing []string) {
	s.Mutex.Lock()
	defer s.Mutex.Unlock()

	trigger := os.Getenv("CASE_10_TRIGGER_UPLOAD")
	if on, ok := p.GetBool(trigger); ok && !p.IsCarried(trigger) {
		if on && !s.VacuumTriggerOn {
			s.VacuumCollecting = true
			s.VacuumCollectSince = now
			s.VacuumValues = make(map[string]any, len(vacuumValueEnvs))
		}
		s.VacuumTriggerOn = on
	}
	if !s.VacuumCollecting {
		return nil, nil
	}

	for _, v := range vacuumValueEnvs {
		if val, found := freshGet(p, os.Getenv(v.env)); found && val != nil {
			s.VacuumValues[v.field] = val
		}
	}

	if len(s.VacuumValues) == len(vacuumValueEnvs) {
		values = s.VacuumValues
		s.VacuumCollecting, s.VacuumValues = false, nil
		return values, nil
	}
	if now.Sub(s.VacuumCollectSince) < vacuumCollectMax {
		return nil, nil
	}
	for _, v := range vacuumValueEnvs {
		if _, ok := s.VacuumValues[v.field]; !ok {
			missing = append(missing, fmt.Sprintf("%s (%q)", v.env, os.Getenv(v.env)))
		}
	}
	s.VacuumCollecting, s.VacuumValues = false, nil
	return nil, missing
}
