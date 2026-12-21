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
	"fmt"
	"testing"
)

// discard is a Subscriber that takes every message and keeps none.
type discard struct{}

func (discard) Deliver(Message) bool { return true }

// withPatterns returns a Gateway whose default group has n pattern subscriptions that
// match nothing under /orders.
func withPatterns(b *testing.B, n int) *Gateway {
	b.Helper()

	g := NewGateway(Options{})
	b.Cleanup(g.Close)
	for i := range n {
		pattern := []string{"/p%d/*", "/p%d/**/ee", "/*/p%d/*"}[i%3]
		if _, err := g.Subscribe("", fmt.Sprintf(pattern, i), discard{}); err != nil {
			b.Fatal(err)
		}
	}
	return g
}

var patternCounts = []int{0, 100, 10_000}

// BenchmarkDispatchToAQueue sends to a destination that has a queue: no tree is walked.
func BenchmarkDispatchToAQueue(b *testing.B) {
	for _, n := range patternCounts {
		b.Run(fmt.Sprintf("patterns=%d", n), func(b *testing.B) {
			g := withPatterns(b, n)
			if _, err := g.Subscribe("", "/orders/a", discard{}); err != nil {
				b.Fatal(err)
			}
			m := Message{Destination: "/orders/a", Body: []byte("hello")}
			b.ReportAllocs()
			for b.Loop() {
				if err := g.Dispatch(m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDispatchToNoQueue sends to a destination with no queue, so the patterns of its
// group are walked to see whether one matches it.
func BenchmarkDispatchToNoQueue(b *testing.B) {
	for _, n := range patternCounts {
		b.Run(fmt.Sprintf("patterns=%d", n), func(b *testing.B) {
			g := withPatterns(b, n)
			m := Message{Destination: "/orders/a/b", Body: []byte("hello")}
			b.ReportAllocs()
			for b.Loop() {
				if err := g.Dispatch(m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDispatchPattern sends to a pattern that matches each of n queues.
func BenchmarkDispatchPattern(b *testing.B) {
	for _, n := range []int{1, 100, 10_000} {
		b.Run(fmt.Sprintf("queues=%d", n), func(b *testing.B) {
			g := NewGateway(Options{})
			b.Cleanup(g.Close)
			for i := range n {
				if _, err := g.Subscribe("", fmt.Sprintf("/orders/%d", i), discard{}); err != nil {
					b.Fatal(err)
				}
			}
			m := Message{Destination: "/orders/*", Body: []byte("hello")}
			b.ReportAllocs()
			for b.Loop() {
				if err := g.Dispatch(m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCheckDestination checks a destination of MaxDestinationSegments segments.
func BenchmarkCheckDestination(b *testing.B) {
	for b.Loop() {
		if err := checkDestination("/s0/s1/s2/s3/s4/s5/s6/**"); err != nil {
			b.Fatal(err)
		}
	}
}
