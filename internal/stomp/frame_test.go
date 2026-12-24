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

import "testing"

func TestFrameAppendTo(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame Frame
		want  string
	}{
		{
			name: "headers and a body",
			frame: Frame{
				Command: Send,
				Headers: []Header{{"destination", "/queue/orders"}},
				Body:    []byte("hello"),
			},
			want: "SEND\ndestination:/queue/orders\n\nhello\x00",
		},
		{
			name:  "no headers and no body",
			frame: Frame{Command: Disconnect},
			want:  "DISCONNECT\n\n\x00",
		},
		{
			name: "headers keep their order",
			frame: Frame{
				Command: Message,
				Headers: []Header{
					{"subscription", "sub-0"},
					{"message-id", "7"},
					{"destination", "/queue/orders"},
				},
			},
			want: "MESSAGE\nsubscription:sub-0\nmessage-id:7\ndestination:/queue/orders\n\n\x00",
		},
		{
			name: "header values are escaped",
			frame: Frame{
				Command: Error,
				Headers: []Header{{"message", "not found: /queue/a\nsecond line"}},
			},
			want: "ERROR\nmessage:not found\\c /queue/a\\nsecond line\n\n\x00",
		},
		{
			name: "header names are escaped",
			frame: Frame{
				Command: Message,
				Headers: []Header{{"x\nmessage-id:forged", "1"}},
			},
			want: "MESSAGE\nx\\nmessage-id\\cforged:1\n\n\x00",
		},
		{
			name: "CONNECTED header values are not escaped",
			frame: Frame{
				Command: Connected,
				Headers: []Header{{"version", "1.2"}, {"session", `a:b\c`}},
			},
			want: "CONNECTED\nversion:1.2\nsession:a:b\\c\n\n\x00",
		},
		{
			name: "CONNECT header values are not escaped",
			frame: Frame{
				Command: Connect,
				Headers: []Header{{"passcode", `p:w\d`}},
			},
			want: "CONNECT\npasscode:p:w\\d\n\n\x00",
		},
		{
			name: "an empty header value",
			frame: Frame{
				Command: Send,
				Headers: []Header{{"receipt", ""}},
			},
			want: "SEND\nreceipt:\n\n\x00",
		},
		{
			name: "the body is written as it is",
			frame: Frame{
				Command: Message,
				Headers: []Header{{"content-length", "7"}},
				Body:    []byte("a\x00b:\\\r\n"),
			},
			want: "MESSAGE\ncontent-length:7\n\na\x00b:\\\r\n\x00",
		},
		{
			name:  "a heartbeat is one line feed",
			frame: Frame{Command: Heartbeat},
			want:  "\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := string(tc.frame.AppendTo(nil)); got != tc.want {
				t.Fatalf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestFrameAppendToKeepsWhatIsAlreadyThere(t *testing.T) {
	first := Frame{Command: Send, Headers: []Header{{"destination", "/queue/a"}}, Body: []byte("1")}
	second := Frame{Command: Disconnect}

	buf := first.AppendTo(nil)
	buf = second.AppendTo(buf)

	want := "SEND\ndestination:/queue/a\n\n1\x00" + "DISCONNECT\n\n\x00"
	if got := string(buf); got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func TestFrameHeader(t *testing.T) {
	f := Frame{
		Command: Send,
		Headers: []Header{
			{"destination", "/queue/a"},
			{"receipt", ""},
			{"destination", "/queue/b"},
		},
	}

	for _, tc := range []struct {
		name   string
		want   string
		wantOK bool
	}{
		{"destination", "/queue/a", true},
		{"receipt", "", true},
		{"content-length", "", false},
		{"Destination", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := f.Header(HeaderName(tc.name))
			if got != tc.want || ok != tc.wantOK {
				t.Fatalf("Header(%q) = %q, %v, want %q, %v", tc.name, got, ok, tc.want, tc.wantOK)
			}
		})
	}

	if got, ok := (Frame{}).Header("destination"); got != "" || ok {
		t.Fatalf("Header on a frame without headers = %q, %v, want \"\", false", got, ok)
	}
}
