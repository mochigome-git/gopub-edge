// Package lotlist reads the FUTEC inspection machine's lot list
// (LotList.dat, on the NAS share) and turns each lot into an
// "external_lot" post (source "futec") for gokafka.
//
// LotList.dat layout (worked out from a real file and its CSV export,
// 2026-12-21; FUTEC MaxEye.ST160, header version 2):
//
//	header, 16 bytes: u32 version (2), u32 record count, u32 0, u32 0
//	then one 1024-byte record per lot, little-endian:
//	  @0    u32  slot index (0, 1, 2 ...)
//	  @4    UTF-16LE, 64 chars  lot number (as typed by the operator)
//	  @132  UTF-16LE, 64 chars  job name (model, e.g. SDC220)
//	  @260  SYSTEMTIME          inspection start (wall clock, ms)
//	  @276  SYSTEMTIME          inspection end (all zero = not finished)
//	  @292  u32 x6              start length m, end length m, records,
//	                            total defects, total images, saved images
//	  @316  u32 x10             ランク1..10 (first set)
//	  @356  u32 x10             ランク1..10 (second set)
//	  @396  u32                 maintenance records
//	  @400  u32                 edge records
//	  @404  UTF-16LE, 3 x 32    Comment 1..3 (empty in the sample: unverified)
//	  @596  u32                 ロット番号(ハード) — 保存番号 + 1; fixed per lot
//
// The file is pre-allocated to 64 MiB; only header + count*1024 bytes
// are used, so that is all we read.
package lotlist

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf16"
)

const (
	HeaderSize = 16
	RecordSize = 1024

	// KnownVersion is the only header version the layout above was
	// checked against. Anything else stops the reader instead of
	// publishing garbage after a FUTEC software update.
	KnownVersion = 2

	// MaxRecords is what fits in the pre-allocated 64 MiB file.
	MaxRecords = (64*1024*1024 - HeaderSize) / RecordSize
)

// Header is the file's first 16 bytes.
type Header struct {
	Version uint32
	Count   uint32
}

// Lot is one decoded record.
type Lot struct {
	Slot        uint32
	LotNoRaw    string
	JobName     string
	StartedAt   time.Time // wall clock, zone meaningless
	EndedAt     time.Time // zero while the lot is still being inspected
	StartLenM   uint32
	EndLenM     uint32
	Records     uint32
	Defects     uint32
	Images      uint32
	SavedImages uint32
	RankA       [10]uint32
	RankB       [10]uint32
	Maintenance uint32
	Edge        uint32
	Comments    [3]string
	LotKey      uint32 // ロット番号(ハード)
	Hash        string // sha256 of the raw record — changes on any amendment
}

// Finished reports whether the machine has written an end time.
func (l Lot) Finished() bool { return !l.EndedAt.IsZero() }

// SaveNo is 保存番号 as the CSV export shows it (lot key - 1).
func (l Lot) SaveNo() int64 { return int64(l.LotKey) - 1 }

// ParseHeader checks and decodes the first 16 bytes.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, fmt.Errorf("lotlist: header too short (%d bytes)", len(b))
	}
	h := Header{
		Version: binary.LittleEndian.Uint32(b[0:4]),
		Count:   binary.LittleEndian.Uint32(b[4:8]),
	}
	if h.Version != KnownVersion {
		return h, fmt.Errorf("lotlist: unknown file version %d (reader knows %d) — layout may have changed", h.Version, KnownVersion)
	}
	if h.Count > MaxRecords {
		return h, fmt.Errorf("lotlist: record count %d is more than the file can hold", h.Count)
	}
	return h, nil
}

// ParseRecord decodes one 1024-byte record. want is the slot it was read
// from; a record whose own index doesn't match is treated as torn (the
// machine was writing it) and rejected.
func ParseRecord(b []byte, want uint32) (Lot, error) {
	if len(b) != RecordSize {
		return Lot{}, fmt.Errorf("lotlist: record is %d bytes, want %d", len(b), RecordSize)
	}
	u32 := func(off int) uint32 { return binary.LittleEndian.Uint32(b[off : off+4]) }

	l := Lot{Slot: u32(0)}
	if l.Slot != want {
		return l, fmt.Errorf("lotlist: slot %d holds index %d", want, l.Slot)
	}
	l.LotNoRaw = utf16String(b[4:132])
	l.JobName = utf16String(b[132:260])

	var ok bool
	if l.StartedAt, ok = systemTime(b[260:276]); !ok || l.StartedAt.IsZero() {
		return l, fmt.Errorf("lotlist: slot %d has no valid start time", want)
	}
	if l.EndedAt, ok = systemTime(b[276:292]); !ok {
		return l, fmt.Errorf("lotlist: slot %d has an invalid end time", want)
	}

	l.StartLenM, l.EndLenM = u32(292), u32(296)
	l.Records, l.Defects = u32(300), u32(304)
	l.Images, l.SavedImages = u32(308), u32(312)
	for i := 0; i < 10; i++ {
		l.RankA[i] = u32(316 + 4*i)
		l.RankB[i] = u32(356 + 4*i)
	}
	l.Maintenance, l.Edge = u32(396), u32(400)
	for i := 0; i < 3; i++ {
		l.Comments[i] = utf16String(b[404+64*i : 404+64*(i+1)])
	}
	l.LotKey = u32(596)
	if l.LotKey == 0 {
		return l, fmt.Errorf("lotlist: slot %d has no lot key (ロット番号(ハード))", want)
	}

	sum := sha256.Sum256(b)
	l.Hash = hex.EncodeToString(sum[:])
	return l, nil
}

// ParseFile decodes header + records from the used part of the file.
// A torn or invalid record is skipped and reported in errs; the rest are
// still returned.
func ParseFile(b []byte) (Header, []Lot, []error, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return h, nil, nil, err
	}
	need := HeaderSize + int(h.Count)*RecordSize
	if len(b) < need {
		return h, nil, nil, fmt.Errorf("lotlist: file has %d bytes, header says %d records (%d bytes)", len(b), h.Count, need)
	}
	lots := make([]Lot, 0, h.Count)
	var errs []error
	for i := uint32(0); i < h.Count; i++ {
		off := HeaderSize + int(i)*RecordSize
		l, err := ParseRecord(b[off:off+RecordSize], i)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		lots = append(lots, l)
	}
	return h, lots, errs, nil
}

// utf16String decodes a NUL-terminated UTF-16LE field.
func utf16String(b []byte) string {
	u := make([]uint16, 0, len(b)/2)
	for i := 0; i+1 < len(b); i += 2 {
		c := binary.LittleEndian.Uint16(b[i:])
		if c == 0 {
			break
		}
		u = append(u, c)
	}
	return string(utf16.Decode(u))
}

// systemTime decodes a Windows SYSTEMTIME (8 x u16: year, month,
// weekday, day, hour, minute, second, ms). All zero = not set (ok, zero
// time). Anything out of range is not ok.
func systemTime(b []byte) (time.Time, bool) {
	var v [8]int
	allZero := true
	for i := range v {
		v[i] = int(binary.LittleEndian.Uint16(b[2*i:]))
		if v[i] != 0 {
			allZero = false
		}
	}
	if allZero {
		return time.Time{}, true
	}
	y, mo, d, h, mi, s, ms := v[0], v[1], v[3], v[4], v[5], v[6], v[7]
	if y < 2000 || y > 2100 || mo < 1 || mo > 12 || d < 1 || d > 31 ||
		h > 23 || mi > 59 || s > 59 || ms > 999 {
		return time.Time{}, false
	}
	return time.Date(y, time.Month(mo), d, h, mi, s, ms*int(time.Millisecond), time.UTC), true
}

// lotNoRe finds a lot number such as L-12637962 (any case).
var lotNoRe = regexp.MustCompile(`(?i)\bL-\d{5,}\b`)

// CleanLotNo splits what the operator typed into the lot number and the
// note after it: "    L-12637972 THIS JR NO USE EA" → ("L-12637972",
// "THIS JR NO USE EA"). Text without an L- number is kept whole, with
// spaces collapsed ("TEST 01", "00429").
func CleanLotNo(raw string) (lotNo, note string) {
	s := strings.Join(strings.Fields(raw), " ")
	if m := lotNoRe.FindStringIndex(s); m != nil {
		lotNo = strings.ToUpper(s[m[0]:m[1]])
		note = strings.TrimSpace(s[:m[0]] + " " + s[m[1]:])
		return lotNo, strings.Join(strings.Fields(note), " ")
	}
	return s, ""
}
