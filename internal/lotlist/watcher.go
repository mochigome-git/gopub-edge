package lotlist

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// Source names this reader's lots in production.external_lot.
const Source = "futec"

// Poster is the part of mqttpub.Publisher the watcher needs. Publish
// returning nil means the post is either sent or safely in the disk
// outbox, so the watcher can remember it as done.
type Poster interface {
	Publish(data map[string]any) error
}

// Config is everything the watcher needs; see cmd/lotlist for the env vars.
type Config struct {
	Path         string // LotList.dat on the mounted NAS share
	StateFile    string // remembers which version of each lot was sent
	TenantID     string // ps-dashboard tenant
	DeviceID     string // the inspection machine's device id
	LineDeviceID string // gopub-edge machine on the same line (optional, for the join)
	// ReadingsDeviceID: when set, the newest lot is also posted as plain
	// readings for this device (like PLC registers), so it can be used in
	// the metric schema and realtime events. Keys get ReadingsPrefix.
	ReadingsDeviceID string
	ReadingsPrefix   string
	Interval         time.Duration // how often to check the file
	FullEvery        time.Duration // re-read even if the file time looks unchanged
}

// Watcher polls the lot list and posts every lot that is new or changed.
// It compares a hash of each record with the last one it sent, so a lot
// renamed weeks later is sent again and gokafka updates its row.
type Watcher struct {
	cfg  Config
	pub  Poster
	sent map[uint32]string // lot key → hash of the version last sent

	lastReadings string // hash of the lot last sent as readings

	lastMod  time.Time
	lastSize int64
	lastFull time.Time
}

// NewWatcher loads the saved state (if any).
func NewWatcher(cfg Config, pub Poster) *Watcher {
	w := &Watcher{cfg: cfg, pub: pub, sent: map[uint32]string{}}
	w.loadState()
	return w
}

// Run polls until stop is closed.
func (w *Watcher) Run(stop <-chan struct{}) {
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		if err := w.Poll(); err != nil {
			log.Printf("[lotlist] ⚠ %v", err)
		}
		select {
		case <-stop:
			return
		case <-t.C:
		}
	}
}

// Poll reads the file once (if it changed) and posts new/changed lots.
func (w *Watcher) Poll() error {
	fi, err := os.Stat(w.cfg.Path)
	if err != nil {
		return fmt.Errorf("cannot see %s: %w (is the NAS share mounted?)", w.cfg.Path, err)
	}
	due := w.cfg.FullEvery > 0 && time.Since(w.lastFull) >= w.cfg.FullEvery
	if !due && fi.ModTime().Equal(w.lastMod) && fi.Size() == w.lastSize {
		return nil
	}

	b, err := w.readStable()
	if err != nil {
		return err
	}
	h, lots, bad, err := ParseFile(b)
	if err != nil {
		return err
	}
	for _, e := range bad {
		log.Printf("[lotlist] skipping record: %v", e)
	}

	posted := 0
	var postErr error
	for _, l := range lots {
		if w.sent[l.LotKey] == l.Hash {
			continue
		}
		prev, seen := w.sent[l.LotKey]
		if err := w.pub.Publish(w.payload(l)); err != nil {
			postErr = fmt.Errorf("post lot %d: %w", l.LotKey, err) // retried next poll
			break
		}
		w.sent[l.LotKey] = l.Hash
		posted++
		switch {
		case !seen:
			log.Printf("[lotlist] new lot %d %q (%s)%s", l.LotKey, l.LotNoRaw, l.JobName, inProgress(l))
		case prev != l.Hash:
			log.Printf("[lotlist] lot %d changed → %q%s", l.LotKey, l.LotNoRaw, inProgress(l))
		}
	}
	if posted > 0 {
		if err := w.saveState(); err != nil {
			log.Printf("[lotlist] ⚠ cannot save state: %v (lots may be re-sent after a restart; harmless)", err)
		}
	}

	if postErr != nil {
		return postErr
	}
	if err := w.postCurrentReadings(lots); err != nil {
		return err // file time not stored → retried next poll
	}
	// Only remember the file time once everything in it was handled,
	// so a failed post is retried on the next poll.
	w.lastMod, w.lastSize, w.lastFull = fi.ModTime(), fi.Size(), time.Now()
	if posted > 0 {
		log.Printf("[lotlist] %d lot(s) in file, %d posted", h.Count, posted)
	}
	return nil
}

func inProgress(l Lot) string {
	if l.Finished() {
		return ""
	}
	return " — still inspecting"
}

// readStable reads the used part of the file twice and only accepts it
// when both reads agree, so a record the machine is half-way through
// writing is never posted.
func (w *Watcher) readStable() ([]byte, error) {
	a, err := readUsed(w.cfg.Path)
	if err != nil {
		return nil, err
	}
	time.Sleep(200 * time.Millisecond)
	b, err := readUsed(w.cfg.Path)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(a, b) {
		return nil, fmt.Errorf("file changed while reading — trying again next poll")
	}
	return a, nil
}

// readUsed reads the header and then only the records it says are in use
// (the file itself is a pre-allocated 64 MiB).
func readUsed(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	hb := make([]byte, HeaderSize)
	if _, err := io.ReadFull(f, hb); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	h, err := ParseHeader(hb)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, HeaderSize+int(h.Count)*RecordSize)
	copy(buf, hb)
	if _, err := io.ReadFull(f, buf[HeaderSize:]); err != nil {
		return nil, fmt.Errorf("read %d records: %w", h.Count, err)
	}
	return buf, nil
}

// wallClock formats a machine time without an offset; gokafka applies
// the tenant's timezone.
func wallClock(t time.Time) string { return t.Format("2006-01-02T15:04:05.000") }

func (w *Watcher) payload(l Lot) map[string]any {
	lotNo, note := CleanLotNo(l.LotNoRaw)
	out := map[string]any{
		"source":       Source,
		"source_key":   strconv.FormatUint(uint64(l.LotKey), 10),
		"lot_no_raw":   l.LotNoRaw,
		"lot_no":       lotNo,
		"lot_note":     note,
		"model_name":   l.JobName,
		"defect_count": l.Defects,
		"row_hash":     l.Hash,
		// FUTEC-specific fields: data jsonb in production.external_lot.
		"data": map[string]any{
			"lot_key":             l.LotKey,
			"save_no":             l.SaveNo(),
			"slot":                l.Slot,
			"start_len_m":         l.StartLenM,
			"end_len_m":           l.EndLenM,
			"records":             l.Records,
			"total_images":        l.Images,
			"saved_images":        l.SavedImages,
			"rank_a":              l.RankA,
			"rank_b":              l.RankB,
			"maintenance_records": l.Maintenance,
			"edge_records":        l.Edge,
			"comments":            l.Comments,
		},
	}
	if w.cfg.LineDeviceID != "" {
		out["line_device_id"] = w.cfg.LineDeviceID
	}
	p := map[string]any{
		"tenant_id":  w.cfg.TenantID,
		"device_id":  w.cfg.DeviceID,
		"kind":       "external_lot",
		"started_at": wallClock(l.StartedAt),
		"output":     out,
	}
	if l.Finished() {
		p["ended_at"] = wallClock(l.EndedAt)
	}
	return p
}

// currentLot is the newest lot in the list (highest lot key).
func currentLot(lots []Lot) (Lot, bool) {
	var cur Lot
	found := false
	for _, l := range lots {
		if !found || l.LotKey > cur.LotKey {
			cur, found = l, true
		}
	}
	return cur, found
}

// postCurrentReadings sends the newest lot as plain readings for
// ReadingsDeviceID whenever it changes (new lot, rename, end time, counts).
func (w *Watcher) postCurrentReadings(lots []Lot) error {
	if w.cfg.ReadingsDeviceID == "" {
		return nil
	}
	cur, ok := currentLot(lots)
	if !ok || cur.Hash == w.lastReadings {
		return nil
	}
	if err := w.pub.Publish(w.readingsPayload(cur)); err != nil {
		return fmt.Errorf("post current lot readings: %w", err)
	}
	w.lastReadings = cur.Hash
	log.Printf("[lotlist] current lot readings → device %s: %q (%s)%s", w.cfg.ReadingsDeviceID, cur.LotNoRaw, cur.JobName, inProgress(cur))
	return nil
}

func (w *Watcher) readingsPayload(l Lot) map[string]any {
	p := w.cfg.ReadingsPrefix
	lotNo, _ := CleanLotNo(l.LotNoRaw)
	running := 0
	if !l.Finished() {
		running = 1
	}
	return map[string]any{
		"tenant_id": w.cfg.TenantID,
		"device_id": w.cfg.ReadingsDeviceID,
		"readings": map[string]any{
			p + "lot_no":       lotNo,
			p + "lot_no_raw":   l.LotNoRaw,
			p + "model_name":   l.JobName,
			p + "defect_count": l.Defects,
			p + "records":      l.Records,
			p + "save_no":      l.SaveNo(),
			p + "end_len_m":    l.EndLenM,
			p + "running":      running,
		},
	}
}

// state file: {"<lot key>": "<hash>"}.
func (w *Watcher) loadState() {
	b, err := os.ReadFile(w.cfg.StateFile)
	if err != nil {
		if !os.IsNotExist(err) {
			log.Printf("[lotlist] ⚠ cannot read state %s: %v — every lot will be sent once", w.cfg.StateFile, err)
		}
		return
	}
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		log.Printf("[lotlist] ⚠ state %s is corrupt (%v) — every lot will be sent once", w.cfg.StateFile, err)
		return
	}
	for k, v := range m {
		if n, err := strconv.ParseUint(k, 10, 32); err == nil {
			w.sent[uint32(n)] = v
		}
	}
	log.Printf("[lotlist] loaded state for %d lot(s)", len(w.sent))
}

func (w *Watcher) saveState() error {
	m := make(map[string]string, len(w.sent))
	for k, v := range w.sent {
		m[strconv.FormatUint(uint64(k), 10)] = v
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(w.cfg.StateFile), 0o755); err != nil {
		return err
	}
	tmp := w.cfg.StateFile + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, w.cfg.StateFile)
}
