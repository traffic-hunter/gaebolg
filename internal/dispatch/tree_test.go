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
	"slices"
	"testing"
)

// treeOf returns a tree that holds each path under its own segments.
func treeOf(paths ...string) *tree[string] {
	t := &tree[string]{}
	for _, p := range paths {
		t.put(segments(p), p)
	}
	return t
}

func checkFound(t *testing.T, what string, got, want []string) {
	t.Helper()

	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s found %q, want %q", what, got, want)
	}
}

func TestSegments(t *testing.T) {
	for _, tc := range []struct {
		path string
		want []string
	}{
		{"/orders", []string{"orders"}},
		{"/orders/a/b", []string{"orders", "a", "b"}},
		{"/orders/*", []string{"orders", "*"}},
		{"/a/**/**/b", []string{"a", "**", "b"}}, // one ** matches what two do
		{"/**/**", []string{"**"}},
		{"/a/**/*/**/b", []string{"a", "**", "*", "**", "b"}},
	} {
		if got := segments(tc.path); !slices.Equal(got, tc.want) {
			t.Errorf("segments(%q) = %q, want %q", tc.path, got, tc.want)
		}
	}
}

func TestTreeSearchFindsThePathsAPatternMatches(t *testing.T) {
	paths := treeOf(
		"/orders",
		"/orders/a",
		"/orders/b",
		"/orders/a/x",
		"/orders/a/x/ee",
		"/queue/ee",
		"/queue/a/ee",
		"/queue/a/b/ee",
		"/queue/a/b",
		"/prices",
	)

	for _, tc := range []struct {
		pattern string
		want    []string
	}{
		{"/orders/a", []string{"/orders/a"}},
		{"/orders/c", nil},
		{"/orders/*", []string{"/orders/a", "/orders/b"}},
		{"/orders/**", []string{"/orders", "/orders/a", "/orders/b", "/orders/a/x", "/orders/a/x/ee"}},
		{"/*", []string{"/orders", "/prices"}}, // /queue holds nothing of its own
		{"/**", []string{
			"/orders", "/orders/a", "/orders/b", "/orders/a/x", "/orders/a/x/ee",
			"/queue/ee", "/queue/a/ee", "/queue/a/b/ee", "/queue/a/b", "/prices",
		}},
		{"/queue/*/ee", []string{"/queue/a/ee"}},
		{"/queue/**/ee", []string{"/queue/ee", "/queue/a/ee", "/queue/a/b/ee"}},
		{"/queue/*/**/ee", []string{"/queue/a/ee", "/queue/a/b/ee"}}, // one token or more
		{"/**/ee", []string{"/orders/a/x/ee", "/queue/ee", "/queue/a/ee", "/queue/a/b/ee"}},
		{"/**/**/ee", []string{"/orders/a/x/ee", "/queue/ee", "/queue/a/ee", "/queue/a/b/ee"}},
		{"/orders/**/x/**", []string{"/orders/a/x", "/orders/a/x/ee"}},
		{"/*/*/*", []string{"/orders/a/x", "/queue/a/ee", "/queue/a/b"}},
		{"/nothing/**", nil},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			checkFound(t, "search "+tc.pattern, paths.search(segments(tc.pattern)), tc.want)
		})
	}
}

func TestTreeMatchFindsThePatternsAPathMatches(t *testing.T) {
	patterns := treeOf(
		"/orders/a",
		"/orders/*",
		"/orders/**",
		"/*",
		"/**",
		"/**/ee",
		"/queue/*/ee",
		"/queue/**/ee",
		"/a/**/b/**/c",
	)

	for _, tc := range []struct {
		path string
		want []string
	}{
		{"/orders", []string{"/orders/**", "/*", "/**"}},
		{"/orders/a", []string{"/orders/a", "/orders/*", "/orders/**", "/**"}},
		{"/orders/a/b", []string{"/orders/**", "/**"}},
		{"/queue/ee", []string{"/**", "/**/ee", "/queue/**/ee"}},
		{"/queue/a/ee", []string{"/**", "/**/ee", "/queue/*/ee", "/queue/**/ee"}},
		{"/queue/a/b/ee", []string{"/**", "/**/ee", "/queue/**/ee"}},
		{"/a/b/c", []string{"/**", "/a/**/b/**/c"}},
		{"/a/x/b/y/z/c", []string{"/**", "/a/**/b/**/c"}},
		{"/a/b/b/c/c", []string{"/**", "/a/**/b/**/c"}}, // many ways to match, one result
		{"/prices", []string{"/*", "/**"}},
	} {
		t.Run(tc.path, func(t *testing.T) {
			checkFound(t, "match "+tc.path, patterns.match(segments(tc.path)), tc.want)
		})
	}
}

func TestTreeHoldsSeveralValuesAtOnePath(t *testing.T) {
	tr := &tree[string]{}
	tr.put(segments("/orders"), "first")
	tr.put(segments("/orders"), "second")

	checkFound(t, "search /orders", tr.search(segments("/orders")), []string{"first", "second"})

	tr.delete(segments("/orders"), "first")
	checkFound(t, "search /orders", tr.search(segments("/orders")), []string{"second"})
}

func TestTreeDeleteTakesAwayEmptyNodes(t *testing.T) {
	tr := treeOf("/orders/a/b", "/orders/c")

	tr.delete(segments("/orders/a/b"), "/orders/a/b")
	if tr.root.children["orders"].children["a"] != nil {
		t.Fatal("the nodes of /orders/a/b are still there with nothing under them")
	}

	tr.delete(segments("/orders/c"), "/orders/c")
	if len(tr.root.children) != 0 {
		t.Fatalf("root has %d children, want none", len(tr.root.children))
	}
}

func TestTreeDeleteOfAMissingValueDoesNothing(t *testing.T) {
	tr := treeOf("/orders")

	tr.delete(segments("/orders"), "another")
	tr.delete(segments("/prices"), "/prices")
	tr.delete(segments("/orders/a"), "/orders/a")

	checkFound(t, "search /**", tr.search(segments("/**")), []string{"/orders"})
}
