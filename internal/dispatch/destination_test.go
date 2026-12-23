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
	"strings"
	"testing"
)

func TestCheckDestinationAccepts(t *testing.T) {
	for _, path := range []string{
		"/orders",
		"/orders/created",
		"/a",
		"/a/b/c/d",
		"/Orders_2026-12",
		"/topic/price.stock.AAPL", // a dot is a character like any other
		"/orders/*",
		"/orders/**",
		"/*",
		"/**",
		"/orders/*/created",
		"/queue/**/ee",
		"/a/**/b/**/c",
		"/a/b/c/d/e/f/g/h",             // MaxDestinationSegments
		"/**/b/*/d/e/f/g/h",            // a wildcard counts as a segment
		"/" + strings.Repeat("a", 255), // MaxDestinationBytes
	} {
		t.Run(path, func(t *testing.T) {
			if err := checkDestination(path); err != nil {
				t.Fatalf("checkDestination(%q) returned %v, want nil", path, err)
			}
		})
	}
}

func TestCheckDestinationRejects(t *testing.T) {
	for _, path := range []string{
		"",
		"/",
		"orders",           // no leading slash
		"//orders",         // empty segment
		"/orders/",         // trailing slash
		"/orders//created", // empty segment in the middle
		"/orders*",         // a wildcard is a segment of its own
		"/or*ders",         // a wildcard is a segment of its own
		"/orders/***",      // two stars at most
		"/orders/*/",       // trailing slash
		"/or ders",         // space
		"/orders.*",        // a wildcard is a segment of its own, and a dot starts none
		"/orders\n",        // a line feed at the end must not slip past the end anchor
		" /orders",         // leading space
		"/주문",              // ASCII letters only
	} {
		t.Run(path, func(t *testing.T) {
			err := checkDestination(path)
			if !errors.Is(err, ErrInvalidDestination) {
				t.Fatalf("checkDestination(%q) returned %v, want ErrInvalidDestination", path, err)
			}
		})
	}
}

func TestCheckDestinationLimits(t *testing.T) {
	for _, tc := range []struct {
		path, reason string
	}{
		{"/a/b/c/d/e/f/g/h/i", "9 segments; at most 8"},
		{"/a/**/**/d/e/f/g/h/i", "9 segments; at most 8"},
		{"/" + strings.Repeat("a", 256), "257 bytes; at most 256"},
		{strings.Repeat("/a", 200), "400 bytes; at most 256"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			err := checkDestination(tc.path)
			if !errors.Is(err, ErrInvalidDestination) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("checkDestination(%.20q...) returned %v, want ErrInvalidDestination with %q", tc.path, err, tc.reason)
			}
		})
	}
}

func TestNormalizeGroup(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
	}{
		{"missing", "", DefaultGroup},
		{"blank", " ", DefaultGroup},
		{"only whitespace", "\t\n", DefaultGroup},
		{"default by name", "default", DefaultGroup},
		{"letters and digits", "teamA1", "teamA1"},
		{"dash and underscore", "team-a_b", "team-a_b"},
		{"64 characters", strings.Repeat("a", 64), strings.Repeat("a", 64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeGroup(tc.in)
			if err != nil {
				t.Fatalf("normalizeGroup(%q) returned %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("normalizeGroup(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestNormalizeGroupRejects(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
	}{
		{"65 characters", strings.Repeat("a", 65)},
		{"space inside", "team a"},
		{"leading space", " team"}, // not blank, so it is checked as a name
		{"dot", "team.a"},
		{"slash", "/team"},
		{"not ASCII", "팀"},
		{"line feed at the end", "team\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeGroup(tc.in)
			if !errors.Is(err, ErrInvalidGroup) {
				t.Fatalf("normalizeGroup(%q) = %q, %v, want ErrInvalidGroup", tc.in, got, err)
			}
		})
	}
}
