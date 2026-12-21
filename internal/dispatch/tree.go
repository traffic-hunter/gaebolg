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

// The wildcard segments of a pattern.
const (
	anyOne  = "*"  // exactly one segment
	anyMany = "**" // zero or more segments
)

// tree is a trie of path segments. Each node holds the values put at its path. It answers
// in both directions: search takes a pattern and finds the values at the paths it
// matches, and match takes a path and finds the values at the patterns that match it. A
// tree is not safe for concurrent use.
type tree[T comparable] struct {
	root node[T]
}

type node[T comparable] struct {
	children map[string]*node[T]
	values   []T
}

// put adds v at path.
func (t *tree[T]) put(path []string, v T) {
	n := &t.root
	for _, s := range path {
		child := n.children[s]
		if child == nil {
			if n.children == nil {
				n.children = make(map[string]*node[T])
			}
			child = &node[T]{}
			n.children[s] = child
		}
		n = child
	}
	n.values = append(n.values, v)
}

// delete takes v away from path, and the nodes that hold nothing once it is gone.
func (t *tree[T]) delete(path []string, v T) {
	t.root.delete(path, v)
}

// delete takes v away from path below n and reports whether n is left empty.
func (n *node[T]) delete(path []string, v T) bool {
	if len(path) == 0 {
		for i, w := range n.values {
			if w == v {
				n.values = append(n.values[:i:i], n.values[i+1:]...)
				break
			}
		}
	} else if child := n.children[path[0]]; child != nil && child.delete(path[1:], v) {
		delete(n.children, path[0])
	}
	return len(n.values) == 0 && len(n.children) == 0
}

// search returns the values at the paths pattern matches, each once.
func (t *tree[T]) search(pattern []string) []T {
	s := walk[T]{seen: make(map[visit[T]]bool)}
	s.search(&t.root, pattern)
	return s.values
}

// match returns the values at the patterns that match path, each once. The tree holds
// patterns, and path has no wildcard.
func (t *tree[T]) match(path []string) []T {
	s := walk[T]{seen: make(map[visit[T]]bool)}
	s.match(&t.root, path)
	return s.values
}

// walk is one search or match. A ** can reach the same node at the same point of the
// pattern or path in many ways, so each visit is made once, which bounds the work by the
// nodes times the segments. Values are taken only where nothing is left to go, so each
// node gives its values once.
type walk[T comparable] struct {
	seen   map[visit[T]]bool
	values []T
}

type visit[T comparable] struct {
	n    *node[T]
	rest int // segments of the pattern or path still to go
}

func (w *walk[T]) first(n *node[T], rest int) bool {
	v := visit[T]{n, rest}
	if w.seen[v] {
		return false
	}
	w.seen[v] = true
	return true
}

func (w *walk[T]) take(n *node[T]) {
	w.values = append(w.values, n.values...)
}

func (w *walk[T]) search(n *node[T], pattern []string) {
	if !w.first(n, len(pattern)) {
		return
	}
	if len(pattern) == 0 {
		w.take(n)
		return
	}
	switch s := pattern[0]; s {
	case anyMany:
		w.search(n, pattern[1:]) // no segment
		for _, child := range n.children {
			w.search(child, pattern) // one more, and maybe more after it
		}
	case anyOne:
		for _, child := range n.children {
			w.search(child, pattern[1:])
		}
	default:
		if child := n.children[s]; child != nil {
			w.search(child, pattern[1:])
		}
	}
}

func (w *walk[T]) match(n *node[T], path []string) {
	if !w.first(n, len(path)) {
		return
	}
	if many := n.children[anyMany]; many != nil {
		for i := range len(path) + 1 { // ** takes the first i segments
			w.match(many, path[i:])
		}
	}
	if len(path) == 0 {
		w.take(n)
		return
	}
	if child := n.children[path[0]]; child != nil {
		w.match(child, path[1:])
	}
	if one := n.children[anyOne]; one != nil {
		w.match(one, path[1:])
	}
}
