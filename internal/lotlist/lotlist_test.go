package lotlist

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unicode/utf16"
)

func putUTF16(b []byte, s string) {
	for i, c := range utf16.Encode([]rune(s)) {
		binary.LittleEndian.PutUint16(b[2*i:], c)
	}
}

func putTime(b []byte, t time.Time) {
	v := []int{t.Year(), int(t.Month()), int(t.Weekday()), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond() / 1e6}
	for i, x := range v {
		binary.LittleEndian.PutUint16(b[2*i:], uint16(x))
	}
}

type testLot struct {
	lot, job   string
	start, end time.Time
	key        uint32
	defects    uint32
}

func buildFile(lots []testLot) []byte {
	b := make([]byte, HeaderSize+len(lots)*RecordSize+4096) // trailing zero padding like the real file
	binary.LittleEndian.PutUint32(b[0:], KnownVersion)
	binary.LittleEndian.PutUint32(b[4:], uint32(len(lots)))
	for i, l := range lots {
		r := b[HeaderSize+i*RecordSize : HeaderSize+(i+1)*RecordSize]
		binary.LittleEndian.PutUint32(r[0:], uint32(i))
		putUTF16(r[4:132], l.lot)
		putUTF16(r[132:260], l.job)
		putTime(r[260:276], l.start)
		if !l.end.IsZero() {
			putTime(r[276:292], l.end)
		}
		binary.LittleEndian.PutUint32(r[296:], 14585)
		binary.LittleEndian.PutUint32(r[304:], l.defects)
		binary.LittleEndian.PutUint32(r[316:], 2) // ランク1
		binary.LittleEndian.PutUint32(r[352:], 3) // ランク10
		binary.LittleEndian.PutUint32(r[596:], l.key)
	}
	return b
}

var (
	t0 = time.Date(2026, 12, 21, 13, 57, 19, 633e6, time.UTC)
	t1 = time.Date(2026, 12, 21, 14, 46, 3, 700e6, time.UTC)
)

func TestParseFile(t *testing.T) {
	b := buildFile([]testLot{
		{"L-12637962  THIS JR NO USE E.A", "SDC220", t0, t1, 11147, 5},
		{"     00429", "SDC220", t0, time.Time{}, 11148, 0},
	})
	h, lots, bad, err := ParseFile(b)
	if err != nil || len(bad) != 0 {
		t.Fatal(err, bad)
	}
	if h.Count != 2 || len(lots) != 2 {
		t.Fatalf("count %d, lots %d", h.Count, len(lots))
	}
	l := lots[0]
	if l.LotNoRaw != "L-12637962  THIS JR NO USE E.A" || l.JobName != "SDC220" ||
		!l.StartedAt.Equal(t0) || !l.EndedAt.Equal(t1) || l.LotKey != 11147 || l.SaveNo() != 11146 ||
		l.Defects != 5 || l.EndLenM != 14585 || l.RankA[0] != 2 || l.RankA[9] != 3 {
		t.Fatalf("bad decode: %+v", l)
	}
	if lots[1].Finished() {
		t.Fatal("lot without end time should be in progress")
	}
}

func TestParseRejectsUnknownVersionAndTornRecord(t *testing.T) {
	b := buildFile([]testLot{{"A", "J", t0, t1, 1, 0}})
	binary.LittleEndian.PutUint32(b[0:], 3)
	if _, _, _, err := ParseFile(b); err == nil {
		t.Fatal("version 3 should be refused")
	}
	b = buildFile([]testLot{{"A", "J", t0, t1, 1, 0}, {"B", "J", t0, t1, 2, 0}})
	binary.LittleEndian.PutUint32(b[HeaderSize+RecordSize:], 7) // wrong slot index
	_, lots, bad, err := ParseFile(b)
	if err != nil || len(lots) != 1 || len(bad) != 1 {
		t.Fatalf("want 1 good 1 bad, got %d/%d (%v)", len(lots), len(bad), err)
	}
}

func TestCleanLotNo(t *testing.T) {
	for raw, want := range map[string][2]string{
		"L-12637962  THIS JR NO USE E.A":   {"L-12637962", "THIS JR NO USE E.A"},
		"    L-12637972 THIS JR NO USE EA": {"L-12637972", "THIS JR NO USE EA"},
		"L-11633412   NEED TO REWIND  ":    {"L-11633412", "NEED TO REWIND"},
		"L-12637952":                       {"L-12637952", ""},
		"     00429":                       {"00429", ""},
		"TEST 01":                          {"TEST 01", ""},
		"l-12345678":                       {"L-12345678", ""},
	} {
		n, note := CleanLotNo(raw)
		if n != want[0] || note != want[1] {
			t.Errorf("%q → %q, %q; want %q, %q", raw, n, note, want[0], want[1])
		}
	}
}

type fakePub struct{ posts []map[string]any }

func (f *fakePub) Publish(d map[string]any) error { f.posts = append(f.posts, d); return nil }

func TestWatcherSendsNewAndAmendedLotsOnce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "LotList.dat")
	lots := []testLot{
		{"L-12637962", "SDC220", t0, t1, 11147, 5},
		{"L-12637972", "SDC220", t0, time.Time{}, 11148, 1},
	}
	write := func(mod time.Time) {
		if err := os.WriteFile(path, buildFile(lots), 0o644); err != nil {
			t.Fatal(err)
		}
		os.Chtimes(path, mod, mod)
	}
	cfg := Config{Path: path, StateFile: filepath.Join(dir, "state.json"), TenantID: "t", DeviceID: "d", Interval: time.Second}
	pub := &fakePub{}

	write(t0)
	w := NewWatcher(cfg, pub)
	if err := w.Poll(); err != nil {
		t.Fatal(err)
	}
	if len(pub.posts) != 2 {
		t.Fatalf("first poll: %d posts, want 2", len(pub.posts))
	}
	if _, ok := pub.posts[1]["ended_at"]; ok {
		t.Fatal("in-progress lot must not carry ended_at")
	}

	// Nothing changed → nothing sent.
	write(t1)
	w.Poll()
	if len(pub.posts) != 2 {
		t.Fatalf("unchanged file re-sent lots: %d posts", len(pub.posts))
	}

	// Operator renames the OLD lot, and the current one finishes.
	lots[0].lot = "L-12637962  THIS JR NO USE E.A"
	lots[1].end = t1
	write(t1.Add(time.Minute))
	w.Poll()
	if len(pub.posts) != 4 {
		t.Fatalf("after amendment: %d posts, want 4", len(pub.posts))
	}
	out := pub.posts[2]["output"].(map[string]any)
	if out["source"] != "futec" || out["source_key"] != "11147" || out["lot_no"] != "L-12637962" || out["lot_note"] != "THIS JR NO USE E.A" || out["model_name"] != "SDC220" {
		t.Fatalf("amended post: %+v", out)
	}
	if pub.posts[2]["kind"] != "external_lot" || pub.posts[3]["ended_at"] != "2026-12-21T14:46:03.700" {
		t.Fatalf("bad post: %+v / %+v", pub.posts[2], pub.posts[3])
	}

	// Restart: state file stops a re-send.
	pub2 := &fakePub{}
	w2 := NewWatcher(cfg, pub2)
	w2.Poll()
	if len(pub2.posts) != 0 {
		t.Fatalf("restart re-sent %d lots", len(pub2.posts))
	}
}

func TestCurrentLotReadings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "LotList.dat")
	lots := []testLot{
		{"L-12637962", "SDC220", t0, t1, 11147, 5},
		{"  L-12637972 NOTE", "SDC220", t0, time.Time{}, 11148, 1},
	}
	write := func(mod time.Time) {
		os.WriteFile(path, buildFile(lots), 0o644)
		os.Chtimes(path, mod, mod)
	}
	cfg := Config{Path: path, StateFile: filepath.Join(dir, "s.json"), TenantID: "t", DeviceID: "d",
		ReadingsDeviceID: "line", ReadingsPrefix: "futec_", Interval: time.Second}
	pub := &fakePub{}
	w := NewWatcher(cfg, pub)

	write(t0)
	if err := w.Poll(); err != nil {
		t.Fatal(err)
	}
	if len(pub.posts) != 3 { // 2 lots + 1 readings
		t.Fatalf("%d posts, want 3", len(pub.posts))
	}
	r := pub.posts[2]
	rd := r["readings"].(map[string]any)
	if r["device_id"] != "line" || r["kind"] != nil || rd["futec_lot_no"] != "L-12637972" ||
		rd["futec_model_name"] != "SDC220" || rd["futec_defect_count"] != uint32(1) || rd["futec_running"] != 1 {
		t.Fatalf("bad readings post: %+v", r)
	}

	// Change to an OLD lot only → no new readings (current lot unchanged).
	lots[0].lot = "L-12637962 RENAMED"
	write(t1)
	w.Poll()
	if len(pub.posts) != 4 {
		t.Fatalf("%d posts, want 4", len(pub.posts))
	}

	// Current lot finishes → readings re-sent.
	lots[1].end = t1
	write(t1.Add(time.Minute))
	w.Poll()
	if len(pub.posts) != 6 {
		t.Fatalf("%d posts, want 6", len(pub.posts))
	}
	if pub.posts[5]["readings"].(map[string]any)["futec_running"] != 0 {
		t.Fatal("finished lot should report running 0")
	}
}
