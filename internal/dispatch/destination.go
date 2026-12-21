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
	"regexp"
	"strings"
)

const DefaultGroup = "default"

// A destination is segments that each start with a slash. A segment of * or ** makes it a
// pattern: * stands for exactly one segment, ** for zero or more.
var destPattern = regexp.MustCompile(`^(/([a-zA-Z0-9_-]+|\*\*?))+$`)
var groupPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

var (
	ErrInvalidDestination = errors.New("dispatch: invalid destination")
	ErrInvalidGroup       = errors.New("dispatch: invalid group")
)

func checkDestination(path string) error {
	if !destPattern.MatchString(path) {
		return fmt.Errorf("%w: %q", ErrInvalidDestination, path)
	}

	return nil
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
	if !groupPattern.MatchString(name) {
		return "", fmt.Errorf("%w: %q", ErrInvalidGroup, name)
	}

	return name, nil
}
