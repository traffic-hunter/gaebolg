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
	"sync"
	"testing"
)

// treesEmpty reports whether g holds no queue and no pattern subscription in its trees.
func treesEmpty(g *Gateway) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.paths.root.children) == 0 && len(g.patterns.root.children) == 0
}

func TestPatternSubscriberGetsTheDestinationsItMatches(t *testing.T) {
	g := NewGateway(Options{})
	pattern := newRecorder()
	exact := newRecorder()
	subscribe(t, g, "", "/orders/*", pattern)
	subscribe(t, g, "", "/orders/a", exact)

	dispatch(t, g, Message{ID: "1", Destination: "/orders/a"})
	if m := pattern.next(t); m.Destination != "/orders/a" || m.ID != "1" {
		t.Fatalf("pattern subscriber got %+v, want message 1 to /orders/a", m)
	}
	exact.next(t)

	// /orders/b has no subscriber of its own: the pattern is enough to get it a queue.
	dispatch(t, g, Message{ID: "2", Destination: "/orders/b"})
	if m := pattern.next(t); m.Destination != "/orders/b" || m.ID != "2" {
		t.Fatalf("pattern subscriber got %+v, want message 2 to /orders/b", m)
	}

	dispatch(t, g, Message{Destination: "/orders"})
	dispatch(t, g, Message{Destination: "/orders/a/x"})
	pattern.none(t)
	exact.none(t)
}

func TestPatternSubscriberJoinsQueuesThatAlreadyExist(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/queue/ee", newRecorder())
	subscribe(t, g, "", "/queue/a/b/ee", newRecorder())
	subscribe(t, g, "", "/queue/a/b", newRecorder())

	pattern := newRecorder()
	subscribe(t, g, "", "/queue/**/ee", pattern)

	dispatch(t, g, Message{Destination: "/queue/ee"})
	dispatch(t, g, Message{Destination: "/queue/a/b"})
	dispatch(t, g, Message{Destination: "/queue/a/b/ee"})

	// Each destination has a queue of its own, so the two may come in either order.
	got := []string{pattern.next(t).Destination, pattern.next(t).Destination}
	checkFound(t, "the pattern subscriber", got, []string{"/queue/ee", "/queue/a/b/ee"})
	pattern.none(t)
}

func TestPatternSubscriptionStaysInItsGroup(t *testing.T) {
	g := NewGateway(Options{})
	inA := newRecorder()
	subscribe(t, g, "a", "/orders/*", inA)

	dispatch(t, g, Message{Destination: "/orders/x"})
	dispatch(t, g, Message{Group: "b", Destination: "/orders/x"})
	inA.none(t)

	dispatch(t, g, Message{Group: "a", Destination: "/orders/x"})
	if m := inA.next(t); m.Group != "a" {
		t.Fatalf("got %+v, want the message to group a", m)
	}
}

func TestOneSubscriberGetsAMessageOnceForEachSubscription(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()
	subscribe(t, g, "", "/orders/a", r)
	subscribe(t, g, "", "/orders/*", r)
	subscribe(t, g, "", "/orders/**", r)

	dispatch(t, g, Message{Destination: "/orders/a"})

	for range 3 {
		r.next(t)
	}
	r.none(t)
}

func TestPatternSendReachesEveryQueueItMatches(t *testing.T) {
	g := NewGateway(Options{})
	matched := map[string]*recorder{
		"/queue/ee":     newRecorder(),
		"/queue/a/ee":   newRecorder(),
		"/queue/a/b/ee": newRecorder(),
	}
	for destination, r := range matched {
		subscribe(t, g, "", destination, r)
	}
	other := newRecorder()
	subscribe(t, g, "", "/queue/a/b", other)

	dispatch(t, g, Message{ID: "7", Destination: "/queue/**/ee", Body: []byte("hello")})

	for destination, r := range matched {
		m := r.next(t)
		if m.Destination != destination || m.ID != "7" || string(m.Body) != "hello" {
			t.Errorf("subscriber of %s got %+v, want message 7 to %s", destination, m, destination)
		}
	}
	other.none(t)
	if s := g.Stats(); s.Received != 1 || s.Patterns != 1 || s.Queued != 3 {
		t.Fatalf("received %d, %d to a pattern, and queued %d; want 1, 1 and 3", s.Received, s.Patterns, s.Queued)
	}
}

func TestPatternSendReachesPatternSubscribersThroughTheirQueues(t *testing.T) {
	g := NewGateway(Options{})
	pattern := newRecorder()
	subscribe(t, g, "", "/orders/a", newRecorder())
	subscribe(t, g, "", "/orders/*", pattern)

	dispatch(t, g, Message{Destination: "/orders/**"})

	if m := pattern.next(t); m.Destination != "/orders/a" {
		t.Fatalf("got %+v, want the message the queue of /orders/a holds", m)
	}
}

func TestPatternSendWithNoQueueIsDropped(t *testing.T) {
	g := NewGateway(Options{})
	pattern := newRecorder()
	// A pattern subscription alone makes no queue, so a pattern SEND has nowhere to go.
	subscribe(t, g, "", "/orders/*", pattern)

	dispatch(t, g, Message{Destination: "/orders/*"})

	pattern.none(t)
	if s := g.Stats(); s.Dropped != 1 || s.Queued != 0 {
		t.Fatalf("dropped %d and queued %d, want 1 and 0", s.Dropped, s.Queued)
	}
}

func TestPatternSendSucceedsWhenAnyQueueTakesIt(t *testing.T) {
	g := NewGateway(Options{})
	open := newRecorder()
	subscribe(t, g, "", "/orders/a", newRecorder())
	subscribe(t, g, "", "/orders/b", open)
	setPolicy(t, g, "/orders/a", pause)

	dispatch(t, g, Message{Destination: "/orders/*"})

	open.next(t)
	if s := g.Stats(); s.Queued != 1 || s.RefusedPaused != 1 {
		t.Fatalf("queued %d and refused %d as paused, want 1 and 1", s.Queued, s.RefusedPaused)
	}
}

func TestPatternSendFailsWhenEveryQueueRefusesIt(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/orders/a", newRecorder())
	subscribe(t, g, "", "/orders/b", newRecorder())
	setPolicy(t, g, "/orders/a", pause)
	setPolicy(t, g, "/orders/b", pause)

	if err := g.Dispatch(Message{Destination: "/orders/*"}); !errors.Is(err, ErrPaused) {
		t.Fatalf("Dispatch returned %v, want ErrPaused", err)
	}
	if s := g.Stats(); s.RefusedPaused != 2 {
		t.Fatalf("refused %d as paused, want 2", s.RefusedPaused)
	}
}

// A message that is too large for some queues may still reach the others later, so the error
// that passes is the one to report.
func TestPatternSendReportsARefusalThatPasses(t *testing.T) {
	g := NewGateway(Options{})
	for _, destination := range []string{"/orders/a", "/orders/b", "/orders/c"} {
		subscribe(t, g, "", destination, newRecorder())
		setPolicy(t, g, destination, limit(10, 5))
	}
	m := Message{Destination: "/orders/*", Body: make([]byte, 11)}
	wantDispatchError(t, g, m, ErrMessageTooLarge)

	setPolicy(t, g, "/orders/b", func(p *Policy) { *p = Policy{Paused: true} })
	wantDispatchError(t, g, m, ErrPaused)
}

func TestFanoutCountsTheQueues(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/orders/a", newRecorder())
	subscribe(t, g, "", "/orders/b", newRecorder())
	subscribe(t, g, "", "/orders/c", newRecorder())
	setPolicy(t, g, "/orders/c", pause)

	cases := []struct {
		destination string
		want        Fanout
	}{
		{"/orders/*", Fanout{Queued: 2, Refused: 1}},
		{"/payments/*", Fanout{}},
		{"/orders/a", Fanout{Queued: 1}},
		{"/payments", Fanout{}},
	}
	for _, tc := range cases {
		got, err := g.DispatchFanout(Message{Destination: tc.destination}, 0)
		if err != nil || got != tc.want {
			t.Errorf("DispatchFanout to %s = %+v, %v, want %+v, nil", tc.destination, got, err, tc.want)
		}
	}

	got, err := g.DispatchFanout(Message{Destination: "/orders/c"}, 0)
	if !errors.Is(err, ErrPaused) || got != (Fanout{Refused: 1}) {
		t.Errorf("DispatchFanout to a paused queue = %+v, %v, want {Refused:1}, ErrPaused", got, err)
	}
}

func TestIsPattern(t *testing.T) {
	for destination, want := range map[string]bool{
		"/orders":      false,
		"/orders/*":    true,
		"/**":          true,
		"/queue/**/ee": true,
	} {
		if got := IsPattern(destination); got != want {
			t.Errorf("IsPattern(%q) = %v, want %v", destination, got, want)
		}
	}
}

func TestPatternSendAfterCloseIsRefused(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/orders/a", newRecorder())
	g.Close()

	if err := g.Dispatch(Message{Destination: "/orders/*"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Dispatch returned %v, want ErrClosed", err)
	}
}

func TestQueueMadeForAPatternLastsAsLongAsThePattern(t *testing.T) {
	g := NewGateway(Options{})
	sub := subscribe(t, g, "", "/orders/*", newRecorder())
	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues after a pattern subscription, want none", n)
	}

	dispatch(t, g, Message{Destination: "/orders/a"})
	dispatch(t, g, Message{Destination: "/orders/b"})
	if n := queueCount(g); n != 2 {
		t.Fatalf("%d queues, want one for each destination sent to", n)
	}

	sub.Cancel()
	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues after the pattern was cancelled, want none", n)
	}
	if !treesEmpty(g) {
		t.Fatal("the trees still hold something after every subscription was cancelled")
	}
}

func TestCancelOfAnExactSubscriptionLeavesThePatternItsQueue(t *testing.T) {
	g := NewGateway(Options{})
	pattern := newRecorder()
	exact := subscribe(t, g, "", "/orders/a", newRecorder())
	subscribe(t, g, "", "/orders/*", pattern)

	exact.Cancel()
	dispatch(t, g, Message{Destination: "/orders/a"})

	pattern.next(t)
	if n := queueCount(g); n != 1 {
		t.Fatalf("%d queues, want the one the pattern still holds", n)
	}
}

func TestCancelledPatternGetsNothingMore(t *testing.T) {
	g := NewGateway(Options{})
	pattern := newRecorder()
	exact := newRecorder()
	subscribe(t, g, "", "/orders/a", exact)
	sub := subscribe(t, g, "", "/orders/*", pattern)

	sub.Cancel()
	sub.Cancel()
	dispatch(t, g, Message{Destination: "/orders/a"})
	dispatch(t, g, Message{Destination: "/orders/b"})

	exact.next(t)
	pattern.none(t)
	if n := queueCount(g); n != 1 {
		t.Fatalf("%d queues, want only that of /orders/a", n)
	}
}

func TestPolicyNamesOneDestinationNotAPattern(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/orders/a", newRecorder())

	if _, _, err := g.SetPolicy("", "/orders/*", func(p *Policy) error { pause(p); return nil }); !errors.Is(err, ErrInvalidDestination) {
		t.Errorf("SetPolicy of a pattern = %v, want ErrInvalidDestination", err)
	}
	if _, _, err := g.ResetPolicy("", "/orders/*"); !errors.Is(err, ErrInvalidDestination) {
		t.Errorf("ResetPolicy of a pattern = %v, want ErrInvalidDestination", err)
	}
	if _, _, err := g.Purge("", "/orders/**"); !errors.Is(err, ErrInvalidDestination) {
		t.Errorf("Purge of a pattern = %v, want ErrInvalidDestination", err)
	}
}

func TestPatternsUnderConcurrentUse(t *testing.T) {
	g := NewGateway(Options{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for n := range 200 {
				destination := fmt.Sprintf("/orders/%d", (i+n)%5)
				sub, err := g.Subscribe("", []string{"/orders/*", "/**", destination}[n%3], newRecorderSize(1))
				if err != nil {
					t.Errorf("Subscribe returned %v", err)
					return
				}
				_ = g.Dispatch(Message{Destination: destination})
				_ = g.Dispatch(Message{Destination: "/orders/*"})
				sub.Cancel()
			}
		})
	}
	wg.Wait()

	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues after every subscription was cancelled, want none", n)
	}
	if !treesEmpty(g) {
		t.Fatal("the trees still hold something after every subscription was cancelled")
	}
}
