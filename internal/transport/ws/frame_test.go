// Copyright 2026 traffic-hunter
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ws

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

var testKey = [4]byte{0x37, 0xfa, 0x21, 0x3d}

// frame returns a frame as a client sends it: masked with testKey.
func frame(fin bool, op opcode, payload string) []byte {
	return rawFrame(fin, op, true, payload)
}

func rawFrame(fin bool, op opcode, masked bool, payload string) []byte {
	b := appendHeader(nil, op, len(payload))
	if !fin {
		b[0] &^= 0x80
	}
	p := []byte(payload)
	if masked {
		b[1] |= 0x80
		b = append(b, testKey[:]...)
		unmask(testKey, 0, p)
	}
	return append(b, p...)
}

func closePayload(code uint16, reason string) string {
	return string(binary.BigEndian.AppendUint16(nil, code)) + reason
}

func readHeaderFrom(b []byte) (header, error) {
	return readHeader(bufio.NewReader(bytes.NewReader(b)))
}

func TestReadHeader(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		want header
	}{
		{"text", frame(true, opText, "hello"), header{fin: true, op: opText, masked: true, mask: testKey, length: 5}},
		{"not final", frame(false, opBinary, "a"), header{op: opBinary, masked: true, mask: testKey, length: 1}},
		{"continuation", frame(true, opContinuation, ""), header{fin: true, op: opContinuation, masked: true, mask: testKey}},
		{"125 bytes", frame(true, opText, strings.Repeat("a", 125)), header{fin: true, op: opText, masked: true, mask: testKey, length: 125}},
		{"126 bytes", frame(true, opText, strings.Repeat("a", 126)), header{fin: true, op: opText, masked: true, mask: testKey, length: 126}},
		{"65535 bytes", frame(true, opText, strings.Repeat("a", 65535)), header{fin: true, op: opText, masked: true, mask: testKey, length: 65535}},
		{"65536 bytes", frame(true, opText, strings.Repeat("a", 65536)), header{fin: true, op: opText, masked: true, mask: testKey, length: 65536}},
		{"close", frame(true, opClose, closePayload(1000, "")), header{fin: true, op: opClose, masked: true, mask: testKey, length: 2}},
		{"ping", frame(true, opPing, "x"), header{fin: true, op: opPing, masked: true, mask: testKey, length: 1}},
		{"pong", frame(true, opPong, ""), header{fin: true, op: opPong, masked: true, mask: testKey}},
		{"unmasked", rawFrame(true, opText, false, "hi"), header{fin: true, op: opText, length: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := readHeaderFrom(tt.in)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestReadHeaderRejects(t *testing.T) {
	long := func(n uint64) []byte {
		return binary.BigEndian.AppendUint64([]byte{0x82, 0x80 | 127}, n)
	}
	tests := []struct {
		name string
		in   []byte
	}{
		{"reserved bit 1", []byte{0x80 | 0x40 | 0x1, 0x80}},
		{"reserved bit 2", []byte{0x80 | 0x20 | 0x1, 0x80}},
		{"reserved bit 3", []byte{0x80 | 0x10 | 0x1, 0x80}},
		{"opcode 3", []byte{0x83, 0x80}},
		{"opcode 7", []byte{0x87, 0x80}},
		{"opcode 11", []byte{0x8B, 0x80}},
		{"opcode 15", []byte{0x8F, 0x80}},
		{"16-bit length below 126", []byte{0x82, 0x80 | 126, 0x00, 0x7D}},
		{"64-bit length below 65536", long(0xFFFF)},
		{"64-bit length with the top bit", long(1 << 63)},
		{"fragmented close", frame(false, opClose, "")},
		{"fragmented ping", frame(false, opPing, "")},
		{"ping over 125 bytes", frame(true, opPing, strings.Repeat("a", 126))},
		{"close over 125 bytes", frame(true, opClose, closePayload(1000, strings.Repeat("a", 124)))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := readHeaderFrom(tt.in)
			var ce *closeError
			if !errors.As(err, &ce) || ce.code != closeProtocolError {
				t.Errorf("got %v, want a protocol error", err)
			}
		})
	}
}

func TestReadHeaderEOF(t *testing.T) {
	if _, err := readHeaderFrom(nil); err != io.EOF {
		t.Errorf("empty input: got %v, want io.EOF", err)
	}

	full := frame(true, opText, strings.Repeat("a", 70000))
	for _, n := range []int{1, 2, 5, 9, 13} {
		if _, err := readHeaderFrom(full[:n]); err != io.ErrUnexpectedEOF {
			t.Errorf("%d bytes: got %v, want io.ErrUnexpectedEOF", n, err)
		}
	}
}

func TestAppendHeader(t *testing.T) {
	tests := []struct {
		op   opcode
		n    int
		want []byte
	}{
		{opText, 0, []byte{0x81, 0}},
		{opBinary, 125, []byte{0x82, 125}},
		{opText, 126, []byte{0x81, 126, 0x00, 0x7E}},
		{opText, 65535, []byte{0x81, 126, 0xFF, 0xFF}},
		{opText, 65536, []byte{0x81, 127, 0, 0, 0, 0, 0, 0x01, 0x00, 0x00}},
		{opClose, 2, []byte{0x88, 2}},
		{opPong, 0, []byte{0x8A, 0}},
	}
	for _, tt := range tests {
		got := appendHeader(nil, tt.op, tt.n)
		if !bytes.Equal(got, tt.want) {
			t.Errorf("appendHeader(%v, %d) = % x, want % x", tt.op, tt.n, got, tt.want)
		}
		if len(got) > maxHeaderSize {
			t.Errorf("appendHeader(%v, %d) wrote %d bytes, more than maxHeaderSize", tt.op, tt.n, len(got))
		}
	}
}

// A payload unmasked in pieces of any size comes out the same as in one piece.
func TestUnmaskInPieces(t *testing.T) {
	plain := []byte("The quick brown fox jumps over the lazy dog")
	masked := append([]byte(nil), plain...)
	unmask(testKey, 0, masked)

	for size := 1; size <= 8; size++ {
		got := append([]byte(nil), masked...)
		pos := 0
		for i := 0; i < len(got); i += size {
			pos = unmask(testKey, pos, got[i:min(i+size, len(got))])
		}
		if !bytes.Equal(got, plain) {
			t.Errorf("pieces of %d: got %q", size, got)
		}
	}
}
