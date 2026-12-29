package app

import (
	"context"
	"encoding/binary"
	"io"
	"log"
	"net"
	"sync"
	"testing"

	"gopub-edge/config"
)

const (
	codeM = 0x90
	codeW = 0xB4
)

// fakePLC answers MC protocol 3E binary batch writes and keeps the memory.
type fakePLC struct {
	mu    sync.Mutex
	words map[int]uint16 // W
	bits  map[int]bool   // M
}

func startFakePLC(t *testing.T) (*fakePLC, *Application) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	plc := &fakePLC{words: map[int]uint16{}, bits: map[int]bool{}}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		plc.serve(conn)
	}()

	a, err := NewApplication(config.PlcConfig{
		PlcHost: "127.0.0.1",
		PlcPort: ln.Addr().(*net.TCPAddr).Port,
	}, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return plc, a
}

func (p *fakePLC) serve(conn net.Conn) {
	for {
		header := make([]byte, 9)
		if _, err := io.ReadFull(conn, header); err != nil {
			return
		}
		body := make([]byte, binary.LittleEndian.Uint16(header[7:]))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		// timer(2) command(2) subcommand(2) address(3) device(1) points(2) data
		bitUnits := binary.LittleEndian.Uint16(body[4:]) == 1
		addr := int(body[6]) | int(body[7])<<8 | int(body[8])<<16
		device, points, data := body[9], int(binary.LittleEndian.Uint16(body[10:])), body[12:]

		p.mu.Lock()
		for i := 0; i < points; i++ {
			switch {
			case bitUnits:
				p.bits[addr+i] = data[i/2]>>(4*(1-i%2))&1 == 1
			case device == codeM:
				for b := 0; b < 16; b++ {
					p.bits[addr+16*i+b] = binary.LittleEndian.Uint16(data[2*i:])>>b&1 == 1
				}
			case device == codeW:
				p.words[addr+i] = binary.LittleEndian.Uint16(data[2*i:])
			}
		}
		p.mu.Unlock()

		if _, err := conn.Write([]byte{0xD0, 0, 0, 0xFF, 0xFF, 3, 0, 2, 0, 0, 0}); err != nil {
			return
		}
	}
}

func (p *fakePLC) text(addr, registers int) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := make([]byte, 0, registers*2)
	for i := 0; i < registers; i++ {
		b = binary.LittleEndian.AppendUint16(b, p.words[addr+i])
	}
	return string(b)
}

func write(t *testing.T, a *Application, device string, value any) {
	t.Helper()
	if err := a.WritePLC(context.Background(), device, value); err != nil {
		t.Fatalf("write %s: %v", device, err)
	}
}

// Writing one M bit must leave every other bit alone.
func TestWritePLCBitChangesOnlyThatBit(t *testing.T) {
	plc, a := startFakePLC(t)
	for m := 4340; m < 4380; m++ {
		plc.bits[m] = true
	}

	for _, on := range []bool{false, true} {
		write(t, a, "M,4350,3,1", on)
		plc.mu.Lock()
		for m := 4340; m < 4380; m++ {
			want := m != 4350 || on
			if plc.bits[m] != want {
				t.Errorf("wrote M4350=%v: M%d = %v, want %v", on, m, plc.bits[m], want)
			}
		}
		plc.mu.Unlock()
	}
}

// A shorter text must clear what the previous one left behind.
func TestWritePLCTextClearsOldText(t *testing.T) {
	plc, a := startFakePLC(t)
	for _, text := range []string{"Over 1000 Pa/sec", "Building Data", "Within IQR", "Outlier"} {
		write(t, a, "W,10,4,10", text)
		want := text + string(make([]byte, 20-len(text)))
		if got := plc.text(0x10, 10); got != want {
			t.Errorf("W10 = %q, want %q", got, want)
		}
	}
}

// Text longer than its registers must not run into the next device.
func TestWritePLCTextStaysInItsRegisters(t *testing.T) {
	plc, a := startFakePLC(t)
	write(t, a, "W,1A,4,10", "Building Data")
	write(t, a, "W,10,4,10", "this text is longer than twenty bytes")
	if got := plc.text(0x10, 10); got != "this text is longer " {
		t.Errorf("W10 = %q", got)
	}
	if got := plc.text(0x1A, 10); got != "Building Data"+string(make([]byte, 7)) {
		t.Errorf("W1A = %q, overwritten by the W10 text", got)
	}
}
