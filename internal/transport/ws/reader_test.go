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
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

type control struct {
	op      opcode
	payload string
}

// newTestReader returns a reader of the frames in in and the control frames it answered.
func newTestReader(in io.Reader) (*reader, *[]control) {
	var got []control
	r := &reader{
		r: bufio.NewReader(in),
		control: func(op opcode, payload []byte) {
			got = append(got, control{op, string(payload)})
		},
	}
	return r, &got
}

func frames(fs ...[]byte) []byte {
	return bytes.Join(fs, nil)
}

func TestReaderStreamsPayloads(t *testing.T) {
	big := strings.Repeat("0123456789", 7000)
	tests := []struct {
		name string
		in   []byte
		want string
	}{
		{"one text frame", frame(true, opText, "hello"), "hello"},
		{"one binary frame", frame(true, opBinary, "\x00\xff"), "\x00\xff"},
		{"messages back to back", frames(frame(true, opText, "SEND\n\n\x00"), frame(true, opText, "\n")), "SEND\n\n\x00\n"},
		{"fragments", frames(
			frame(false, opText, "hel"),
			frame(false, opContinuation, ""),
			frame(true, opContinuation, "lo"),
		), "hello"},
		{"control frames between fragments", frames(
			frame(false, opBinary, "a"),
			frame(true, opPing, "p"),
			frame(true, opPong, ""),
			frame(true, opContinuation, "b"),
		), "ab"},
		{"empty frames", frames(frame(true, opText, ""), frame(true, opBinary, ""), frame(true, opText, "x")), "x"},
		{"a character split between fragments", frames(
			frame(false, opText, "\xea\xb0"),
			frame(true, opContinuation, "\x80"),
		), "가"},
		{"64-bit length", frame(true, opBinary, big), big},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, in := range []io.Reader{bytes.NewReader(tt.in), iotest.OneByteReader(bytes.NewReader(tt.in))} {
				r, _ := newTestReader(in)
				got, err := io.ReadAll(r)
				if err != nil {
					t.Fatalf("ReadAll: %v", err)
				}
				if string(got) != tt.want {
					t.Errorf("read %d bytes %.40q, want %d bytes %.40q", len(got), got, len(tt.want), tt.want)
				}
			}
		})
	}
}

func TestReaderAnswersControlFrames(t *testing.T) {
	in := frames(
		frame(true, opPing, "are you there"),
		frame(true, opText, "a"),
		frame(true, opPong, "ignored"),
		frame(true, opPing, ""),
		frame(true, opClose, closePayload(1000, "bye")),
		frame(true, opText, "never read"),
	)
	r, got := newTestReader(bytes.NewReader(in))

	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(data) != "a" {
		t.Errorf("read %q, want %q", data, "a")
	}
	want := []control{
		{opPing, "are you there"},
		{opPing, ""},
		{opClose, closePayload(1000, "bye")},
	}
	if len(*got) != len(want) {
		t.Fatalf("answered %v, want %v", *got, want)
	}
	for i := range want {
		if (*got)[i] != want[i] {
			t.Errorf("control %d is %v, want %v", i, (*got)[i], want[i])
		}
	}

	if _, err := r.Read(make([]byte, 8)); err != io.EOF {
		t.Errorf("Read after the close frame returned %v, want io.EOF", err)
	}
}

func TestReaderAcceptsCloseFrames(t *testing.T) {
	for _, payload := range []string{"", closePayload(1000, ""), closePayload(1001, "going away"), closePayload(1014, ""), closePayload(3000, ""), closePayload(4999, "가")} {
		r, got := newTestReader(bytes.NewReader(frame(true, opClose, payload)))
		if _, err := r.Read(make([]byte, 8)); err != io.EOF {
			t.Errorf("close %q: Read returned %v, want io.EOF", payload, err)
		}
		if len(*got) != 1 || (*got)[0].payload != payload {
			t.Errorf("close %q: answered %v", payload, *got)
		}
	}
}

func TestReaderRejects(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		code uint16
	}{
		{"an unmasked frame", rawFrame(true, opText, false, "hi"), closeProtocolError},
		{"a continuation with no message", frame(true, opContinuation, "x"), closeProtocolError},
		{"a new message inside a fragmented one", frames(frame(false, opText, "a"), frame(true, opText, "b")), closeProtocolError},
		{"a reserved bit", append([]byte{0xC1, 0x80}, testKey[:]...), closeProtocolError},
		{"a fragmented ping", frame(false, opPing, ""), closeProtocolError},
		{"a close frame of one byte", frame(true, opClose, "\x03"), closeProtocolError},
		{"close code 999", frame(true, opClose, closePayload(999, "")), closeProtocolError},
		{"close code 1004", frame(true, opClose, closePayload(1004, "")), closeProtocolError},
		{"close code 1005", frame(true, opClose, closePayload(1005, "")), closeProtocolError},
		{"close code 1006", frame(true, opClose, closePayload(1006, "")), closeProtocolError},
		{"close code 1015", frame(true, opClose, closePayload(1015, "")), closeProtocolError},
		{"close code 2999", frame(true, opClose, closePayload(2999, "")), closeProtocolError},
		{"close code 5000", frame(true, opClose, closePayload(5000, "")), closeProtocolError},
		{"a close reason that is not UTF-8", frame(true, opClose, closePayload(1000, "\xff")), closeInvalidPayload},
		{"a text frame that is not UTF-8", frame(true, opText, "ok\xff"), closeInvalidPayload},
		{"a text message that ends inside a character", frames(
			frame(false, opText, "\xea\xb0"),
			frame(true, opContinuation, ""),
		), closeInvalidPayload},
		{"a surrogate split between fragments", frames(
			frame(false, opText, "\xed"),
			frame(true, opContinuation, "\xa0\x80"),
		), closeInvalidPayload},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, got := newTestReader(bytes.NewReader(tt.in))
			_, err := io.ReadAll(r)
			var ce *closeError
			if !errors.As(err, &ce) || ce.code != tt.code {
				t.Fatalf("got %v, want a close error with code %d", err, tt.code)
			}
			if _, again := r.Read(make([]byte, 8)); again != err {
				t.Errorf("the next Read returned %v, want the same error", again)
			}
			for _, c := range *got {
				if c.op == opClose {
					t.Errorf("answered a close frame the reader rejected")
				}
			}
		})
	}
}

// A binary message needs no UTF-8, even after a text message.
func TestReaderChecksUTF8OnlyInText(t *testing.T) {
	in := frames(
		frame(true, opText, "ok"),
		frame(false, opBinary, "\xff"),
		frame(true, opContinuation, "\xfe"),
	)
	r, _ := newTestReader(bytes.NewReader(in))
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "ok\xff\xfe" {
		t.Errorf("read %q", got)
	}
}

func TestReaderEOF(t *testing.T) {
	r, _ := newTestReader(bytes.NewReader(nil))
	if _, err := r.Read(make([]byte, 8)); err != io.EOF {
		t.Errorf("no frames: got %v, want io.EOF", err)
	}

	cut := frame(true, opText, "hello")
	r, _ = newTestReader(bytes.NewReader(cut[:len(cut)-2]))
	if _, err := io.ReadAll(r); err != io.ErrUnexpectedEOF {
		t.Errorf("a frame cut short: got %v, want io.ErrUnexpectedEOF", err)
	}

	ping := frame(true, opPing, "abc")
	r, _ = newTestReader(bytes.NewReader(ping[:len(ping)-1]))
	if _, err := io.ReadAll(r); err != io.ErrUnexpectedEOF {
		t.Errorf("a ping cut short: got %v, want io.ErrUnexpectedEOF", err)
	}
}
