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
	"runtime"
	"strconv"
	"testing"
	"time"
)

// blocker is a Subscriber that holds on to every message until the test lets it go. A real
// subscriber must not block; this one stands for the time a slow Deliver takes.
type blocker struct {
	entered chan struct{} // gets a value each time Deliver starts
	release chan struct{} // Deliver returns once this is closed
	got     chan Message
}

func newBlocker() *blocker {
	return &blocker{
		entered: make(chan struct{}, 64),
		release: make(chan struct{}),
		got:     make(chan Message, 64),
	}
}

func (b *blocker) Deliver(m Message) bool {
	b.entered <- struct{}{}
	<-b.release
	b.got <- m
	return true
}

// waitEntered waits until Deliver has started on b.
func (b *blocker) waitEntered(t *testing.T) {
	t.Helper()

	select {
	case <-b.entered:
	case <-time.After(time.Second):
		t.Fatal("Deliver was not called")
	}
}

// queueCount returns how many destinations have a queue.
func queueCount(g *Gateway) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.queues)
}

// settledGoroutines returns the goroutine count once it has stopped changing, so
// goroutines still exiting from earlier tests are not counted.
func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for same := 0; same < 10; {
		time.Sleep(10 * time.Millisecond)
		if now := runtime.NumGoroutine(); now == n {
			same++
		} else {
			n, same = now, 0
		}
	}
	return n
}

// waitGoroutines waits until there are no more than want goroutines.
func waitGoroutines(t *testing.T, want int) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > want {
		stacks := make([]byte, 1<<20)
		stacks = stacks[:runtime.Stack(stacks, true)]
		t.Fatalf("%d goroutines, want at most %d\n%s", n, want, stacks)
	}
}

func TestDispatchDoesNotWaitForDelivery(t *testing.T) {
	g := NewGateway(Options{})
	b := newBlocker()
	subscribe(t, g, "", "/orders", b)

	dispatched := make(chan struct{})
	go func() {
		defer close(dispatched)
		for i := range 3 {
			if err := g.Dispatch(Message{Destination: "/orders", Body: []byte(strconv.Itoa(i))}); err != nil {
				t.Errorf("Dispatch returned %v", err)
			}
		}
	}()

	b.waitEntered(t)
	select {
	case <-dispatched:
	case <-time.After(time.Second):
		t.Fatal("Dispatch waited for a subscriber that had not taken the message")
	}

	close(b.release)
	for i := range 3 {
		if m := <-b.got; string(m.Body) != strconv.Itoa(i) {
			t.Fatalf("message %d is %q, want %d", i, m.Body, i)
		}
	}
}

func TestSlowDestinationDoesNotHoldOthers(t *testing.T) {
	g := NewGateway(Options{})
	slow := newBlocker()
	fast := newRecorder()
	subscribe(t, g, "", "/slow", slow)
	subscribe(t, g, "", "/fast", fast)
	t.Cleanup(func() { close(slow.release) })

	dispatch(t, g, Message{Destination: "/slow"})
	slow.waitEntered(t)
	dispatch(t, g, Message{Destination: "/fast"})

	fast.next(t)
}

func TestDispatchKeepsOrder(t *testing.T) {
	const n = 1000
	g := NewGateway(Options{})
	r := newRecorderSize(n)
	subscribe(t, g, "", "/orders", r)

	for i := range n {
		dispatch(t, g, Message{Destination: "/orders", Body: []byte(strconv.Itoa(i))})
	}

	for i := range n {
		if m := r.next(t); string(m.Body) != strconv.Itoa(i) {
			t.Fatalf("message %d is %q, want %d", i, m.Body, i)
		}
	}
}

func TestDestinationWithoutSubscribersHasNoQueue(t *testing.T) {
	g := NewGateway(Options{})

	dispatch(t, g, Message{Destination: "/nobody"})

	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues after a dispatch nobody subscribed to, want 0", n)
	}
}

func TestLastCancelRemovesQueue(t *testing.T) {
	g := NewGateway(Options{})
	first := subscribe(t, g, "", "/orders", newRecorder())
	second := subscribe(t, g, "", "/orders", newRecorder())
	other := subscribe(t, g, "a", "/orders", newRecorder())

	for _, step := range []struct {
		cancel *Subscription
		want   int
	}{
		{nil, 2}, // one queue for /orders in each group
		{first, 2},
		{second, 1},
		{other, 0},
	} {
		if step.cancel != nil {
			step.cancel.Cancel()
		}
		if n := queueCount(g); n != step.want {
			t.Fatalf("%d queues, want %d", n, step.want)
		}
	}
}

func TestCancelEndsQueueGoroutines(t *testing.T) {
	const n = 50
	before := settledGoroutines()
	g := NewGateway(Options{})

	subs := make([]*Subscription, n)
	for i := range subs {
		subs[i] = subscribe(t, g, "", fmt.Sprintf("/d%d", i), newRecorder())
		dispatch(t, g, Message{Destination: fmt.Sprintf("/d%d", i)})
	}
	if during := runtime.NumGoroutine(); during < before+n {
		t.Fatalf("%d goroutines with %d destinations, want at least %d", during, n, before+n)
	}

	for _, sub := range subs {
		sub.Cancel()
	}
	waitGoroutines(t, before)
}

func TestCancelWhileDelivering(t *testing.T) {
	before := settledGoroutines()
	g := NewGateway(Options{})
	b := newBlocker()
	sub := subscribe(t, g, "", "/orders", b)

	for i := range 3 {
		dispatch(t, g, Message{Destination: "/orders", Body: []byte(strconv.Itoa(i))})
	}
	b.waitEntered(t)

	// Cancel does not wait for a Deliver that is running.
	cancelled := make(chan struct{})
	go func() {
		sub.Cancel()
		close(cancelled)
	}()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("Cancel waited for Deliver")
	}

	// The message being delivered arrives; the two behind it are not delivered.
	close(b.release)
	if m := <-b.got; string(m.Body) != "0" {
		t.Fatalf("got %q, want the first message", m.Body)
	}
	select {
	case m := <-b.got:
		t.Fatalf("got %q after Cancel", m.Body)
	case <-time.After(50 * time.Millisecond):
	}
	waitGoroutines(t, before)
}
