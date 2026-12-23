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
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

// checkFrame reports every part of got that differs from want. A nil slice and an empty one
// count as the same.
func checkFrame(t *testing.T, got, want Frame) {
	t.Helper()
	if got.Command != want.Command {
		t.Errorf("command: got %q, want %q", got.Command, want.Command)
	}
	if !slices.Equal(got.Headers, want.Headers) {
		t.Errorf("headers: got %q, want %q", got.Headers, want.Headers)
	}
	if !bytes.Equal(got.Body, want.Body) {
		t.Errorf("body: got %q, want %q", got.Body, want.Body)
	}
}

// checkFrames reads everything d has and compares it with want.
func checkFrames(t *testing.T, d *Decoder, want []Frame) {
	t.Helper()
	for i, w := range want {
		got, err := d.ReadFrame()
		if err != nil {
			t.Fatalf("frame %d: ReadFrame returned %v", i, err)
		}
		checkFrame(t, got, w)
	}
	if _, err := d.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last frame: ReadFrame returned %v, want io.EOF", err)
	}
}

// decodeCase is one frame on the wire and what the decoder makes of it.
type decodeCase struct {
	name string
	in   string
	want Frame
}

func runDecodeCases(t *testing.T, cases []decodeCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDecoder(strings.NewReader(tc.in))
			got, err := d.ReadFrame()
			if err != nil {
				t.Fatalf("ReadFrame returned %v", err)
			}
			checkFrame(t, got, tc.want)
		})
	}
}

func TestDecoderReadFrame(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "headers and a body",
			in:   "SEND\ndestination:/queue/orders\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/orders"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "no headers and no body",
			in:   "DISCONNECT\n\n\x00",
			want: Frame{Command: Disconnect},
		},
		{
			name: "headers keep their order",
			in:   "MESSAGE\nsubscription:sub-0\nmessage-id:7\ndestination:/queue/orders\n\n\x00",
			want: Frame{
				Command: Message,
				Headers: []Header{
					{"subscription", "sub-0"},
					{"message-id", "7"},
					{"destination", "/queue/orders"},
				},
			},
		},
		{
			name: "an empty header value",
			in:   "SEND\nreceipt:\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", ""}},
			},
		},
		{
			name: "the body keeps its line feeds and colons",
			in:   "SEND\ndestination:/queue/a\n\nline one\nkey:value\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}},
				Body:    []byte("line one\nkey:value\n\n"),
			},
		},
		{
			name: "header values are unescaped",
			in:   "ERROR\nmessage:not found\\c /queue/a\\nsecond line\n\n\x00",
			want: Frame{
				Command: Error,
				Headers: []Header{{"message", "not found: /queue/a\nsecond line"}},
			},
		},
		{
			name: "CONNECT header values are not unescaped",
			in:   "CONNECT\npasscode:p:w\\d\n\n\x00",
			want: Frame{
				Command: Connect,
				Headers: []Header{{"passcode", `p:w\d`}},
			},
		},
		{
			name: "CONNECTED header values are not unescaped",
			in:   "CONNECTED\nversion:1.2\nsession:a:b\\c\n\n\x00",
			want: Frame{
				Command: Connected,
				Headers: []Header{{"version", "1.2"}, {"session", `a:b\c`}},
			},
		},
		{
			name: "a heartbeat is one line feed",
			in:   "\n",
			want: Frame{Command: Heartbeat},
		},
	})
}

// stream holds two frames with a heartbeat between them.
const stream = "SEND\ndestination:/queue/a\n\n1\x00" + "\n" + "DISCONNECT\n\n\x00"

var streamFrames = []Frame{
	{Command: Send, Headers: []Header{{"destination", "/queue/a"}}, Body: []byte("1")},
	{Command: Heartbeat},
	{Command: Disconnect},
}

func TestDecoderReadsFramesOneAfterAnother(t *testing.T) {
	checkFrames(t, NewDecoder(strings.NewReader(stream)), streamFrames)
}

// A frame rarely arrives in one read. OneByteReader hands over a byte at a time.
func TestDecoderReadsFramesThatArriveInPieces(t *testing.T) {
	checkFrames(t, NewDecoder(iotest.OneByteReader(strings.NewReader(stream))), streamFrames)
}

func TestDecoderReturnsEOFWhenNothingIsLeft(t *testing.T) {
	d := NewDecoder(strings.NewReader(""))
	if f, err := d.ReadFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("ReadFrame returned %q and %v, want io.EOF", f.Command, err)
	}
}

// STOMP 1.2 lets a line end with a line feed or with a carriage return and a line feed.
func TestDecoderAcceptsCRLFLineEnds(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "headers and a body",
			in:   "SEND\r\ndestination:/queue/orders\r\n\r\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/orders"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "no headers and no body",
			in:   "DISCONNECT\r\n\r\n\x00",
			want: Frame{Command: Disconnect},
		},
		{
			name: "both line ends in one frame",
			in:   "SEND\r\ndestination:/queue/a\nreceipt:r-1\r\n\nhi\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}, {"receipt", "r-1"}},
				Body:    []byte("hi"),
			},
		},
		{
			name: "an escaped carriage return stays in the value",
			in:   "SEND\r\nreceipt:a\\r\r\n\r\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", "a\r"}},
			},
		},
		{
			name: "the body keeps its carriage returns",
			in:   "SEND\r\ndestination:/queue/a\r\n\r\nline one\r\nline two\r\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}},
				Body:    []byte("line one\r\nline two\r\n"),
			},
		},
		{
			name: "a heartbeat",
			in:   "\r\n",
			want: Frame{Command: Heartbeat},
		},
	})
}

// With a content-length header the body is that many bytes, whatever they are.
func TestDecoderReadsBodyByContentLength(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "the body holds NUL bytes",
			in:   "SEND\ndestination:/queue/a\ncontent-length:5\n\na\x00b\x00c\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}, {"content-length", "5"}},
				Body:    []byte("a\x00b\x00c"),
			},
		},
		{
			name: "the body is nothing but NUL bytes",
			in:   "SEND\ncontent-length:3\n\n\x00\x00\x00\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"content-length", "3"}},
				Body:    []byte("\x00\x00\x00"),
			},
		},
		{
			name: "a length of zero",
			in:   "SEND\ncontent-length:0\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"content-length", "0"}},
			},
		},
		{
			name: "a body without NUL bytes",
			in:   "SEND\ncontent-length:5\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"content-length", "5"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "CRLF line ends",
			in:   "MESSAGE\r\ncontent-length:7\r\n\r\na\x00b:\\\r\n\x00",
			want: Frame{
				Command: Message,
				Headers: []Header{{"content-length", "7"}},
				Body:    []byte("a\x00b:\\\r\n"),
			},
		},
	})
}

// binaryStream holds a frame whose body has NUL bytes, then a second frame.
const binaryStream = "SEND\ncontent-length:3\n\n\x00\x01\x00\x00" + "DISCONNECT\n\n\x00"

var binaryStreamFrames = []Frame{
	{Command: Send, Headers: []Header{{"content-length", "3"}}, Body: []byte("\x00\x01\x00")},
	{Command: Disconnect},
}

// The NUL after a counted body belongs to that frame, so the next frame starts right after it.
func TestDecoderReadsTheFrameAfterACountedBody(t *testing.T) {
	checkFrames(t, NewDecoder(strings.NewReader(binaryStream)), binaryStreamFrames)
}

func TestDecoderReadsACountedBodyThatArrivesInPieces(t *testing.T) {
	checkFrames(t, NewDecoder(iotest.OneByteReader(strings.NewReader(binaryStream))), binaryStreamFrames)
}

func TestDecoderReadsWhatAppendToWrote(t *testing.T) {
	frames := []Frame{
		{Command: Connected, Headers: []Header{{"version", "1.2"}, {"session", `a:b\c`}}},
		{
			Command: Send,
			Headers: []Header{{"destination", "/queue/orders"}, {"receipt", "r:1"}},
			Body:    []byte("hello"),
		},
		{Command: Heartbeat},
		{
			Command: Message,
			Headers: []Header{{"subscription", "sub-0"}, {"content-length", "7"}},
			Body:    []byte("a\x00b:\\\r\n"),
		},
		{Command: Error, Headers: []Header{{"message", "not found: /queue/a\nsecond line\r"}}},
		{Command: Disconnect},
	}

	var wire []byte
	for _, f := range frames {
		wire = f.AppendTo(wire)
	}

	checkFrames(t, NewDecoder(bytes.NewReader(wire)), frames)
}

func TestDecoderAcceptsEveryCommand(t *testing.T) {
	for _, cmd := range []Command{
		Stomp, Connect, Connected, Send, Subscribe, Unsubscribe, Ack, Nack,
		Begin, Abort, Commit, Disconnect, Message, Receipt, Error,
	} {
		t.Run(string(cmd), func(t *testing.T) {
			d := NewDecoder(strings.NewReader(string(cmd) + "\n\n\x00"))
			got, err := d.ReadFrame()
			if err != nil {
				t.Fatalf("ReadFrame returned %v", err)
			}
			checkFrame(t, got, Frame{Command: cmd})
		})
	}
}

// A command is read in any case, and the frame carries the upper-case name.
func TestDecoderReadsCommandsInAnyCase(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "lower case",
			in:   "send\ndestination:/queue/a\n\nhi\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}},
				Body:    []byte("hi"),
			},
		},
		{
			name: "mixed case",
			in:   "Disconnect\n\n\x00",
			want: Frame{Command: Disconnect},
		},
		{
			name: "a lower-case connect is not unescaped either",
			in:   "connect\npasscode:p:w\\d\n\n\x00",
			want: Frame{
				Command: Connect,
				Headers: []Header{{"passcode", `p:w\d`}},
			},
		},
	})
}

// checkReadFrameFails reads one frame from in and wants the error to be target and the frame
// to be empty.
func checkReadFrameFails(t *testing.T, in string, target error) {
	t.Helper()
	checkDecoderFails(t, NewDecoder(strings.NewReader(in)), target)
}

// checkDecoderFails reads one frame from d and wants the error to be target and the frame to
// be empty.
func checkDecoderFails(t *testing.T, d *Decoder, target error) {
	t.Helper()
	f, err := d.ReadFrame()
	if !errors.Is(err, target) {
		t.Fatalf("ReadFrame returned %v, want %v", err, target)
	}
	if f.Command != "" || f.Headers != nil || f.Body != nil {
		t.Fatalf("ReadFrame returned the frame %q along with the error", f.Command)
	}
}

func TestDecoderRejectsInvalidFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{"an unknown command", "FOO\n\n\x00"},
		{"a blank command", " \n\n\x00"},
		{"the heartbeat name as a command", "HEARTBEAT\n\n\x00"},
		{"a header line without a colon", "SEND\ndestination\n\n\x00"},
		{"an illegal escape in a header value", "SEND\ndestination:a\\tb\n\n\x00"},
		{"a header value that ends in a backslash", "SEND\ndestination:a\\\n\n\x00"},
		{"content-length is not a number", "SEND\ncontent-length:abc\n\nhello\x00"},
		{"content-length is empty", "SEND\ncontent-length:\n\nhello\x00"},
		{"content-length is negative", "SEND\ncontent-length:-1\n\nhello\x00"},
		{"the body is longer than content-length", "SEND\ncontent-length:3\n\nhello\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkReadFrameFails(t, tc.in, ErrInvalidFrame)
		})
	}
}

// A stream that ends between frames is a clean end and gives io.EOF. One that ends inside a
// frame lost data and gives io.ErrUnexpectedEOF.
func TestDecoderReportsAStreamThatEndsInsideAFrame(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{"in the command", "SEN"},
		{"after the command", "SEND\n"},
		{"in a header", "SEND\ndestination:/queue/a"},
		{"after a header", "SEND\ndestination:/queue/a\n"},
		{"before the body", "SEND\ndestination:/queue/a\n\n"},
		{"in the body", "SEND\ndestination:/queue/a\n\nhel"},
		{"before a counted body", "SEND\ncontent-length:5\n\n"},
		{"in a counted body", "SEND\ncontent-length:5\n\nhel"},
		{"before the NUL of a counted body", "SEND\ncontent-length:5\n\nhello"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkReadFrameFails(t, tc.in, io.ErrUnexpectedEOF)
		})
	}
}

// Header names and values are trimmed, so a client may send either form.
func TestDecoderTrimsHeaderNamesAndValues(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "spaces around the name and the value",
			in:   "SEND\n destination : /queue/a \n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "tabs",
			in:   "SEND\n\tdestination\t:\t/queue/a\t\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}},
			},
		},
		{
			name: "spaces inside a value are kept",
			in:   "SEND\ndestination: /queue/my orders \n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/my orders"}},
			},
		},
		{
			name: "an escaped line feed at the end of a value is kept",
			in:   "SEND\nreceipt: a\\n \n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", "a\n"}},
			},
		},
		{
			name: "a carriage return inside a value is kept",
			in:   "SEND\nreceipt:a\rb\r\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", "a\rb"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "CONNECT values are trimmed too",
			in:   "CONNECT\nlogin: guest \n\n\x00",
			want: Frame{
				Command: Connect,
				Headers: []Header{{"login", "guest"}},
			},
		},
		{
			name: "content-length",
			in:   "SEND\ncontent-length: 5 \n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"content-length", "5"}},
				Body:    []byte("hello"),
			},
		},
	})
}

func TestDecoderKeepsEveryKnownHeader(t *testing.T) {
	for _, name := range []string{
		"accept-version", "host", "login", "passcode", "heart-beat", "version", "session",
		"server", "destination", "id", "ack", "transaction", "receipt", "message-id",
		"subscription", "receipt-id", "message", "content-length", "content-type", "group",
	} {
		t.Run(name, func(t *testing.T) {
			d := NewDecoder(strings.NewReader("SEND\n" + name + ":0\n\n\x00"))
			got, err := d.ReadFrame()
			if err != nil {
				t.Fatalf("ReadFrame returned %v", err)
			}
			checkFrame(t, got, Frame{Command: Send, Headers: []Header{{HeaderName(name), "0"}}})
		})
	}
}

// STOMP 1.2 lets a frame carry any header.
func TestDecoderKeepsHeadersItDoesNotKnow(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "among known ones",
			in:   "SEND\npersistent:true\ndestination:/topic/price\nx-trace:a\\cb\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"persistent", "true"}, {"destination", "/topic/price"}, {"x-trace", "a:b"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "a name in another case is another name",
			in:   "SEND\nDestination:/queue/a\ndestination:/queue/b\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"Destination", "/queue/a"}, {"destination", "/queue/b"}},
			},
		},
		{
			name: "an escaped name",
			in:   "SEND\nx\\ctrace:1\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"x:trace", "1"}},
			},
		},
		{
			name: "a header without a name is dropped",
			in:   "SEND\n:1\nreceipt:r-1\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", "r-1"}},
			},
		},
	})
}

func TestDecoderLimitsTheHeaders(t *testing.T) {
	frame := func(n int) string {
		var b strings.Builder
		b.WriteString("SEND\n")
		for i := range n {
			fmt.Fprintf(&b, "x-%d:%d\n", i, i)
		}
		b.WriteString("x-0:again\n\n\x00") // a repeated header does not count
		return b.String()
	}

	f, err := NewDecoder(strings.NewReader(frame(MaxHeaders))).ReadFrame()
	if err != nil || len(f.Headers) != MaxHeaders {
		t.Errorf("a frame of %d headers: got %d headers and error %v", MaxHeaders, len(f.Headers), err)
	}
	checkReadFrameFails(t, frame(MaxHeaders+1), ErrTooManyHeaders)
}

func TestDecoderChecksEveryHeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{"an illegal escape in the value of an unknown header", "SEND\nx-trace:a\\tb\n\n\x00"},
		{"an illegal escape in a header name", "SEND\nx\\ttrace:abc\n\n\x00"},
		{"an illegal escape in the value of a repeated header", "SEND\nreceipt:r-1\nreceipt:a\\tb\n\n\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkReadFrameFails(t, tc.in, ErrInvalidFrame)
		})
	}
}

func TestDecoderKeepsTheFirstOfARepeatedHeader(t *testing.T) {
	runDecodeCases(t, []decodeCase{
		{
			name: "one after the other",
			in:   "SEND\ndestination:/q1\ndestination:/q2\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/q1"}},
				Body:    []byte("hello"),
			},
		},
		{
			name: "with another header between them",
			in:   "SEND\ndestination:/q1\nreceipt:r-1\ndestination:/q2\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/q1"}, {"receipt", "r-1"}},
			},
		},
		{
			name: "an empty first value still wins",
			in:   "SEND\nreceipt:\nreceipt:r-2\n\n\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"receipt", ""}},
			},
		},
		{
			name: "a second content-length is not read as a number",
			in:   "SEND\ncontent-length:5\ncontent-length:abc\n\nhello\x00",
			want: Frame{
				Command: Send,
				Headers: []Header{{"content-length", "5"}},
				Body:    []byte("hello"),
			},
		},
	})
}

// The limit counts every byte of a frame up to the NUL that ends it, line ends included.
func TestDecoderRejectsFramesOverTheLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{"a body one byte too long", "SEND\n\n" + strings.Repeat("A", 59) + "\x00"},
		{"a body that never ends", "SEND\ndestination:/queue/a\n\n" + strings.Repeat("A", 65)},
		{"bytes are counted and not characters", "SEND\n\n" + strings.Repeat("한", 20) + "\x00"},
		{"a command line that never ends", strings.Repeat("A", 100)},
		{"a header line that never ends", "SEND\ndestination:" + strings.Repeat("a", 100)},
		{"headers the decoder drops", "SEND\n" + strings.Repeat("x-trace:abcdef\n", 8) + "\n\x00"},
		{"content-length says the body is too long", "SEND\ncontent-length:60\n\n" + strings.Repeat("A", 60) + "\x00"},
		{"content-length is far over the limit", "SEND\ncontent-length:1048576\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkDecoderFails(t, NewDecoderSize(strings.NewReader(tc.in), 64), ErrFrameTooLarge)
		})
	}
}

func TestDecoderAcceptsFramesAtTheLimit(t *testing.T) {
	countedHead := "SEND\ndestination:/queue/a\ncontent-length:64\n\n"

	for _, tc := range []struct {
		name  string
		in    string
		limit int
		want  Frame
	}{
		{
			name:  "a body that ends with NUL",
			in:    "SEND\n\n" + strings.Repeat("A", 58) + "\x00",
			limit: 64,
			want:  Frame{Command: Send, Body: bytes.Repeat([]byte("A"), 58)},
		},
		{
			name:  "CRLF line ends",
			in:    "SEND\r\n\r\n" + strings.Repeat("A", 56) + "\x00",
			limit: 64,
			want:  Frame{Command: Send, Body: bytes.Repeat([]byte("A"), 56)},
		},
		{
			name:  "a counted body",
			in:    countedHead + strings.Repeat("A", 64) + "\x00",
			limit: len(countedHead) + 64,
			want: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}, {"content-length", "64"}},
				Body:    bytes.Repeat([]byte("A"), 64),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDecoderSize(iotest.OneByteReader(strings.NewReader(tc.in)), tc.limit)
			checkFrames(t, d, []Frame{tc.want})

			// The same frame is one byte too long for a limit that is one byte smaller.
			d = NewDecoderSize(strings.NewReader(tc.in), tc.limit-1)
			checkDecoderFails(t, d, ErrFrameTooLarge)
		})
	}
}

// The limit is for one frame. A stream of small frames is as long as it likes.
func TestDecoderLimitStartsAgainWithEachFrame(t *testing.T) {
	const one = "SEND\ndestination:/queue/a\ncontent-length:16\n\n" + "AAAAAAAAAAAAAAAA" + "\x00" + "\n"

	var want []Frame
	for range 8 {
		want = append(want,
			Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/a"}, {"content-length", "16"}},
				Body:    []byte("AAAAAAAAAAAAAAAA"),
			},
			Frame{Command: Heartbeat},
		)
	}

	checkFrames(t, NewDecoderSize(strings.NewReader(strings.Repeat(one, 8)), 64), want)
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// A client that never sends the NUL must not make the decoder hold more than a frame's worth.
func TestDecoderStopsReadingSoonAfterTheLimit(t *testing.T) {
	src := &countingReader{r: strings.NewReader("SEND\n\n" + strings.Repeat("A", 1<<20))}

	checkDecoderFails(t, NewDecoderSize(src, 64), ErrFrameTooLarge)

	// The decoder reads ahead in blocks, so it takes a little more than the limit.
	if src.n > 64+8192 {
		t.Fatalf("the decoder read %d bytes of a frame limited to 64", src.n)
	}
}

func TestDecoderDefaultLimit(t *testing.T) {
	if DefaultMaxFrameSize != 65536 {
		t.Fatalf("DefaultMaxFrameSize is %d, want 65536", DefaultMaxFrameSize)
	}

	body := strings.Repeat("A", DefaultMaxFrameSize-len("SEND\n\n"))

	d := NewDecoder(strings.NewReader("SEND\n\n" + body + "\x00"))
	checkFrames(t, d, []Frame{{Command: Send, Body: []byte(body)}})

	d = NewDecoder(strings.NewReader("SEND\n\n" + body + "A\x00"))
	checkDecoderFails(t, d, ErrFrameTooLarge)
}
