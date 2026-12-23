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

package dispatch

import (
	"errors"
	"fmt"
	"strings"
)

const DefaultGroup = "default"

// A destination is segments that each start with a slash and hold letters, digits, _, -
// or dots. A segment of * or ** makes it a pattern: * stands for exactly one segment, ** for
// zero or more. The limits keep the cost of routing one message small.
const (
	MaxDestinationSegments = 8   // a wildcard segment counts as one
	MaxDestinationBytes    = 256 // the leading slash included
	maxGroupBytes          = 64
)

var (
	ErrInvalidDestination = errors.New("dispatch: invalid destination")
	ErrInvalidGroup       = errors.New("dispatch: invalid group")
)

func checkDestination(path string) error {
	if len(path) > MaxDestinationBytes {
		return fmt.Errorf("%w: %.32q... is %d bytes; at most %d", ErrInvalidDestination, path, len(path), MaxDestinationBytes)
	}
	if path == "" || path[0] != '/' {
		return fmt.Errorf("%w: %q", ErrInvalidDestination, path)
	}
	n := 0
	for seg := range strings.SplitSeq(path[1:], "/") {
		if !validSegment(seg) {
			return fmt.Errorf("%w: %q", ErrInvalidDestination, path)
		}
		n++
	}
	if n > MaxDestinationSegments {
		return fmt.Errorf("%w: %q has %d segments; at most %d", ErrInvalidDestination, path, n, MaxDestinationSegments)
	}
	return nil
}

// validSegment reports whether s is a segment of a destination: *, ** or one or more
// letters, digits, _, - or dots.
func validSegment(s string) bool {
	return s == anyOne || s == anyMany || validName(s, ".")
}

// validName reports whether s is one or more letters, digits, _, - or characters of extra.
func validName(s, extra string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if !nameByte(s[i]) && strings.IndexByte(extra, s[i]) < 0 {
			return false
		}
	}
	return true
}

func nameByte(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_' || c == '-'
}

// IsPattern reports whether a valid destination is a pattern.
func IsPattern(path string) bool {
	return strings.Contains(path, anyOne)
}

// segments returns the segments of a valid destination. Two ** in a row match what one
// does, so they come back as one.
func segments(path string) []string {
	all := strings.Split(path[1:], "/")
	out := all[:0]
	for _, s := range all {
		if s == anyMany && len(out) > 0 && out[len(out)-1] == anyMany {
			continue
		}
		out = append(out, s)
	}
	return out
}

func normalizeGroup(name string) (string, error) {
	if strings.TrimSpace(name) == "" {
		return DefaultGroup, nil
	}
	if len(name) > maxGroupBytes || !validName(name, "") {
		return "", fmt.Errorf("%w: %q", ErrInvalidGroup, name)
	}

	return name, nil
}
