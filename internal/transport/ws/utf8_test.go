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
	"testing"
	"unicode/utf8"
)

// check runs s through a utf8Checker cut at the given points and reports whether it is
// valid and complete.
func check(s string, cuts ...int) bool {
	var u utf8Checker
	prev := 0
	for _, c := range append(cuts, len(s)) {
		if !u.write([]byte(s[prev:c])) {
			return false
		}
		prev = c
	}
	return u.complete()
}

func TestUTF8CheckerAgreesWithValidAtEveryCut(t *testing.T) {
	inputs := []string{
		"",
		"hello",
		"가볼그 메시지",
		"€ and 𝄞 and é",
		"\xed\xa0\x80",         // a surrogate half
		"\xc0\xaf",             // an overlong slash
		"\xf4\x90\x80\x80",     // above U+10FFFF
		"abc\xff",              // a byte that never starts a character
		"\xe2\x82",             // the euro sign cut short
		"\xe2\x82A",            // the euro sign with a bad last byte
		"a\x80b",               // a lone continuation byte
		"\xf0\x9d\x84\x9e\x80", // a complete character and a stray byte
	}
	for _, s := range inputs {
		want := utf8.ValidString(s)
		if got := check(s); got != want {
			t.Errorf("%q in one piece: got %v, want %v", s, got, want)
		}
		for i := 0; i <= len(s); i++ {
			if got := check(s, i); got != want {
				t.Errorf("%q cut at %d: got %v, want %v", s, i, got, want)
			}
			for j := i; j <= len(s); j++ {
				if got := check(s, i, j); got != want {
					t.Errorf("%q cut at %d and %d: got %v, want %v", s, i, j, got, want)
				}
			}
		}
	}
}

func TestUTF8CheckerByteByByte(t *testing.T) {
	s := "가볼그 𝄞 €"
	cuts := make([]int, 0, len(s))
	for i := 1; i < len(s); i++ {
		cuts = append(cuts, i)
	}
	if !check(s, cuts...) {
		t.Errorf("%q one byte at a time was rejected", s)
	}
}
