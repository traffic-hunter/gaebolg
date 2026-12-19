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

package stomp

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// fuzzLimit is the frame size limit of the decoders the fuzz tests make. It is small so that
// short inputs reach it.
const fuzzLimit = 256

// errorKind returns which of the errors ReadFrame may give err is, or nil when it is none of
// them.
func errorKind(err error) error {
	for _, kind := range []error{io.EOF, io.ErrUnexpectedEOF, ErrInvalidFrame, ErrFrameTooLarge} {
		if errors.Is(err, kind) {
			return kind
		}
	}
	return nil
}

// readAll reads frames from r until ReadFrame fails and returns them with that error. size is
// how many bytes r holds.
func readAll(t *testing.T, r io.Reader, size int) ([]Frame, error) {
	t.Helper()
	d := NewDecoderSize(r, fuzzLimit)
	var frames []Frame
	for {
		f, err := d.ReadFrame()
		if err != nil {
			if f.Command != "" || f.Headers != nil || f.Body != nil {
				t.Errorf("ReadFrame returned the frame %q along with the error %v", f.Command, err)
			}
			return frames, err
		}
		frames = append(frames, f)

		// Every frame takes at least one byte, so more frames than bytes means the decoder
		// gives frames without reading anything.
		if len(frames) > size {
			t.Fatalf("read %d frames from %d bytes", len(frames), size)
		}
	}
}

// checkDecodedFrame checks what holds for every frame a decoder gives, whatever the bytes were.
func checkDecodedFrame(t *testing.T, f Frame) {
	t.Helper()
	if f.Command == Heartbeat {
		if len(f.Headers) != 0 || len(f.Body) != 0 {
			t.Errorf("heartbeat has headers %q and body %q", f.Headers, f.Body)
		}
		return
	}
	if !f.Command.valid() {
		t.Errorf("command %q is not a STOMP command", f.Command)
	}

	size := len(f.Command) + len(f.Body)
	seen := map[string]bool{}
	for _, h := range f.Headers {
		if !knownHeaders[h.Name] {
			t.Errorf("header %q is not one the decoder keeps", h.Name)
		}
		if seen[h.Name] {
			t.Errorf("header %q is there twice", h.Name)
		}
		seen[h.Name] = true
		size += len(h.Name) + len(h.Value)
	}
	if size > fuzzLimit {
		t.Errorf("frame holds %d bytes, over the limit of %d", size, fuzzLimit)
	}
}

// checkRoundTrip writes f and reads it back.
func checkRoundTrip(t *testing.T, f Frame) {
	t.Helper()
	wire := f.AppendTo(nil)

	// Writing can make a frame longer than it was, so the limit here is the length written.
	d := NewDecoderSize(bytes.NewReader(wire), len(wire))
	got, err := d.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame of %q returned %v", wire, err)
	}
	checkFrame(t, got, f)
	if _, err := d.ReadFrame(); err != io.EOF {
		t.Errorf("after reading %q back: ReadFrame returned %v, want io.EOF", wire, err)
	}
}

func FuzzDecoder(f *testing.F) {
	for _, seed := range []string{
		"SEND\ndestination:/queue/orders\n\nhello\x00",
		"CONNECT\r\naccept-version:1.2\r\nhost:localhost\r\nheart-beat:0,0\r\n\r\n\x00",
		"SEND\ncontent-length:5\n\nhe\x00lo\x00",
		"SEND\ncontent-length:99999999999\n\n\x00",
		"\n",
		"\r\n",
		"MESSAGE\ndestination:/queue/a\\cb\nmessage-id:7\n\nbody\x00DISCONNECT\n\n\x00",
		"ERROR\nmessage:not found\\nsecond line\\r\\\\\n\n\x00",
		"SEND\ndestination:/a\ndestination:/b\nx-custom:1\n\n\x00",
		"SEND\ndestination:/a\nreceipt:r-1\ndestination:/b\n\n\x00",
		"send\n destination : /a \n\n\x00",
		"SUBSCRIBE\nid:0\ndestination:/topic/a\nack:client\n\n\x00\n\n",
		"SEND\ndestination:a\\",
		"SEND\ndestination\n\n\x00",
		"BOGUS\n\n\x00",
		"SEND\n\n" + strings.Repeat("x", fuzzLimit) + "\x00",
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		frames, err := readAll(t, bytes.NewReader(data), len(data))
		kind := errorKind(err)
		if kind == nil {
			t.Fatalf("ReadFrame returned %v, which is none of the errors it may give", err)
		}

		// How the bytes arrive must not change what they decode to.
		slow, slowErr := readAll(t, iotest.OneByteReader(bytes.NewReader(data)), len(data))
		if len(slow) != len(frames) {
			t.Fatalf("one byte at a time: got %d frames, want %d", len(slow), len(frames))
		}
		for i := range frames {
			checkFrame(t, slow[i], frames[i])
		}
		if errorKind(slowErr) != kind {
			t.Errorf("one byte at a time: ReadFrame returned %v, want %v", slowErr, err)
		}

		for _, fr := range frames {
			checkDecodedFrame(t, fr)
			checkRoundTrip(t, fr)
		}
	})
}

func FuzzHeaderEscape(f *testing.F) {
	for _, tc := range escapeCases {
		f.Add(tc.plain)
		f.Add(tc.escaped)
	}
	f.Add(`a\`)
	f.Add(`a\tb`)

	f.Fuzz(func(t *testing.T, s string) {
		escaped := escapeHeader(s)
		if strings.ContainsAny(escaped, ":\r\n") {
			t.Errorf("escapeHeader(%q) = %q, which still has a reserved character", s, escaped)
		}
		got, err := unescapeHeader(escaped)
		if err != nil {
			t.Fatalf("unescapeHeader(%q) returned %v", escaped, err)
		}
		if got != s {
			t.Errorf("unescapeHeader(escapeHeader(%q)) = %q", s, got)
		}

		// s can also be what a client sent. Then it may be refused, but it never grows.
		if plain, err := unescapeHeader(s); err == nil && len(plain) > len(s) {
			t.Errorf("unescapeHeader(%q) = %q, which is longer", s, plain)
		}
	})
}
