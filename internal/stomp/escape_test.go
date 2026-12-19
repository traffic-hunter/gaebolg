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

// escapeCases pairs a header value with the form it takes on the wire.
var escapeCases = []struct {
	name    string
	plain   string
	escaped string
}{
	{"empty", "", ""},
	{"nothing to escape", "/queue/orders", "/queue/orders"},
	{"colon", "a:b", `a\cb`},
	{"line feed", "a\nb", `a\nb`},
	{"carriage return", "a\rb", `a\rb`},
	{"backslash", `a\b`, `a\\b`},
	{"backslash before n", `a\nb`, `a\\nb`},
	{"backslash before c", `a\cb`, `a\\cb`},
	{"every reserved character", "\\:\r\n", `\\\c\r\n`},
	{"only a colon", ":", `\c`},
	{"repeated", "::", `\c\c`},
	{"not ASCII", "주문:값", `주문\c값`},
}

func TestEscapeHeader(t *testing.T) {
	for _, tc := range escapeCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := escapeHeader(tc.plain); got != tc.escaped {
				t.Fatalf("escapeHeader(%q) = %q, want %q", tc.plain, got, tc.escaped)
			}
		})
	}
}

func TestUnescapeHeader(t *testing.T) {
	for _, tc := range escapeCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := unescapeHeader(tc.escaped)
			if err != nil {
				t.Fatalf("unescapeHeader(%q) returned %v", tc.escaped, err)
			}
			if got != tc.plain {
				t.Fatalf("unescapeHeader(%q) = %q, want %q", tc.escaped, got, tc.plain)
			}
		})
	}
}

func TestUnescapeHeaderRejectsIllegalEscapes(t *testing.T) {
	for _, value := range []string{
		`a\`,   // nothing after the backslash
		`\`,    // a backslash alone
		`a\tb`, // \t is not a STOMP escape
		`a\:b`, // a colon is written \c, not \:
		`a\Nb`, // escapes are lower case
		`\\\`,  // an escaped backslash, then a backslash alone
	} {
		t.Run(value, func(t *testing.T) {
			if got, err := unescapeHeader(value); err == nil {
				t.Fatalf("unescapeHeader(%q) = %q, want an error", value, got)
			}
		})
	}
}
