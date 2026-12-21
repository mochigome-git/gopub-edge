// lotlist reads the FUTEC inspection machine's LotList.dat from the NAS
// share (mounted read-only into the container) and posts each new or
// changed lot to EMQX as kind=external_lot (source "futec"). gokafka
// upserts it into production.external_lot, so a lot renamed on the
// machine later updates its existing row. No database connection here.
//
// Env:
//
//	LOTLIST_PATH            path of LotList.dat (default /mnt/futec/LotList.dat)
//	LOTLIST_INTERVAL_S      seconds between checks (default 5)
//	LOTLIST_FULL_READ_MIN   re-read even if the file time looks unchanged (default 10)
//	LOTLIST_DEVICE_ID       device id of the inspection machine (required)
//	LOTLIST_LINE_DEVICE_ID  device id of the line's gopub-edge machine (optional, for the join)
//	LOTLIST_READINGS_DEVICE_ID  optional: also post the newest lot as readings for this
//	                        device (lot_no, model_name, defect_count, ...), like PLC registers
//	LOTLIST_READINGS_PREFIX key prefix for those readings (default "futec_")
//	TENANT_ID               tenant (required)
//	STATE_DIR               state + outbox folder (default "state")
//	EMQX_HOST, EMQX_PORT, EMQX_USERNAME, EMQX_PASSWORD, EMQX_TLS_ON,
//	EMQX_CA_CERTIFICATE, EMQX_CLIENT_CERTIFICATE, EMQX_PRIVATE_KEY,
//	EMQX_INSERT_REQUEST_TOPIC, EMQX_CLIENT_ID_PREFIX — same as gopub-edge
package main

import (
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gopub-edge/internal/lotlist"
	"gopub-edge/internal/mqttpub"
	"gopub-edge/internal/session"
)

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envNum(k string, def float64) float64 {
	if v, err := strconv.ParseFloat(strings.TrimSpace(os.Getenv(k)), 64); err == nil && v > 0 {
		return v
	}
	return def
}

func main() {
	log.SetFlags(log.LstdFlags)

	cfg := lotlist.Config{
		Path:             env("LOTLIST_PATH", "/mnt/futec/LotList.dat"),
		StateFile:        filepath.Join(session.StateDir(), "lotlist_sent.json"),
		TenantID:         env("TENANT_ID", ""),
		DeviceID:         env("LOTLIST_DEVICE_ID", ""),
		LineDeviceID:     env("LOTLIST_LINE_DEVICE_ID", ""),
		ReadingsDeviceID: env("LOTLIST_READINGS_DEVICE_ID", ""),
		ReadingsPrefix:   env("LOTLIST_READINGS_PREFIX", "futec_"),
		Interval:         time.Duration(envNum("LOTLIST_INTERVAL_S", 5) * float64(time.Second)),
		FullEvery:        time.Duration(envNum("LOTLIST_FULL_READ_MIN", 10) * float64(time.Minute)),
	}
	var missing []string
	for k, v := range map[string]string{"TENANT_ID": cfg.TenantID, "LOTLIST_DEVICE_ID": cfg.DeviceID, "EMQX_HOST": os.Getenv("EMQX_HOST")} {
		if v == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		log.Fatalf("[lotlist] missing env: %s", strings.Join(missing, ", "))
	}

	useTLS, _ := strconv.ParseBool(env("EMQX_TLS_ON", "true"))
	emqx := mqttpub.EMQXOptions{
		Broker:         os.Getenv("EMQX_HOST"),
		Port:           env("EMQX_PORT", "8883"),
		Username:       os.Getenv("EMQX_USERNAME"),
		Password:       os.Getenv("EMQX_PASSWORD"),
		ClientIDPrefix: env("EMQX_CLIENT_ID_PREFIX", "gopub-lotlist_publisher_"),
		UseTLS:         useTLS,
		CACert:         os.Getenv("EMQX_CA_CERTIFICATE"),
		ClientCert:     os.Getenv("EMQX_CLIENT_CERTIFICATE"),
		ClientKey:      os.Getenv("EMQX_PRIVATE_KEY"),
	}
	if err := mqttpub.PreflightTLS(emqx); err != nil {
		log.Printf("[lotlist] ⚠ EMQX TLS preflight failed (continuing, will keep retrying): %v", err)
	}
	opts, err := mqttpub.BuildEMQXClientOptions(emqx)
	if err != nil {
		log.Fatalf("[lotlist] EMQX options: %v", err)
	}
	pub, err := mqttpub.NewPublisher(opts, nil, env("EMQX_INSERT_REQUEST_TOPIC", "gopub-edge/devices/payload"), "")
	if err != nil {
		log.Fatalf("[lotlist] EMQX connect: %v", err)
	}
	defer pub.Close()

	log.Printf("[lotlist] watching %s every %v (device %s)", cfg.Path, cfg.Interval, cfg.DeviceID)
	w := lotlist.NewWatcher(cfg, pub)

	stop := make(chan struct{})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; close(stop) }()
	w.Run(stop)
	log.Printf("[lotlist] stopped")
}
