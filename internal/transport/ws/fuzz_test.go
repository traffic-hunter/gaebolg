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
	"bytes"
	"io"
	"testing"
	"unicode/utf8"
)

// The reader never panics, never returns more bytes than it was given, and always ends.
func FuzzReader(f *testing.F) {
	f.Add(frame(true, opText, "hello"))
	f.Add(frames(frame(false, opText, "hel"), frame(true, opPing, "p"), frame(true, opContinuation, "lo")))
	f.Add(frames(frame(false, opText, "\xea\xb0"), frame(true, opContinuation, "\x80")))
	f.Add(frame(true, opClose, closePayload(1000, "bye")))
	f.Add(frame(true, opBinary, string(bytes.Repeat([]byte{0xff}, 300))))
	f.Add(rawFrame(true, opText, false, "hi"))

	f.Fuzz(func(t *testing.T, in []byte) {
		r, _ := newTestReader(bytes.NewReader(in))
		got, err := io.ReadAll(r)
		if len(got) > len(in) {
			t.Fatalf("read %d bytes from %d", len(got), len(in))
		}
		if err == nil {
			if _, again := r.Read(make([]byte, 1)); again != io.EOF {
				t.Fatalf("Read after the end returned %v", again)
			}
		}
	})
}

// The checker agrees with utf8.Valid wherever the text is cut.
func FuzzUTF8Checker(f *testing.F) {
	f.Add([]byte("가볼그"), uint8(1), uint8(4))
	f.Add([]byte("\xed\xa0\x80"), uint8(1), uint8(2))
	f.Add([]byte("a\xf0\x9d\x84\x9e"), uint8(3), uint8(5))

	f.Fuzz(func(t *testing.T, s []byte, i, j uint8) {
		a := min(int(i), len(s))
		b := max(a, min(int(j), len(s)))
		if got, want := check(string(s), a, b), utf8.Valid(s); got != want {
			t.Fatalf("%q cut at %d and %d: got %v, want %v", s, a, b, got, want)
		}
	})
}
