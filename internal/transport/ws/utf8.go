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

import "unicode/utf8"

// utf8Checker checks that a text message is UTF-8 while it arrives in pieces. A character
// may be split between two pieces, so it keeps the start of the last one until the rest
// comes.
type utf8Checker struct {
	tail [utf8.UTFMax]byte
	n    int
}

// write checks p and reports whether the text so far can still be valid.
func (u *utf8Checker) write(p []byte) bool {
	for u.n > 0 && len(p) > 0 {
		u.tail[u.n] = p[0]
		u.n++
		p = p[1:]
		if utf8.FullRune(u.tail[:u.n]) {
			if r, size := utf8.DecodeRune(u.tail[:u.n]); r == utf8.RuneError && size <= 1 {
				return false
			}
			u.n = 0
		}
	}
	if u.n > 0 {
		// p ran out before the character it continues was complete.
		return true
	}

	// Leave a character that p ends in the middle of for the next piece.
	start := len(p)
	for i := len(p) - 1; i >= 0 && i >= len(p)-(utf8.UTFMax-1); i-- {
		if utf8.RuneStart(p[i]) {
			if !utf8.FullRune(p[i:]) {
				start = i
			}
			break
		}
	}
	u.n = copy(u.tail[:], p[start:])
	return utf8.Valid(p[:start])
}

// complete reports whether the text does not end in the middle of a character.
func (u *utf8Checker) complete() bool {
	return u.n == 0
}
