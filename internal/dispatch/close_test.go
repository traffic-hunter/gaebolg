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
	"testing"
	"time"
)

func TestCloseEndsQueueGoroutines(t *testing.T) {
	base := settledGoroutines()

	g := NewGateway(Options{})
	recorders := make([]*recorder, 50)
	for i := range recorders {
		destination := fmt.Sprintf("/orders/%d", i)
		recorders[i] = newRecorder()
		subscribe(t, g, "", destination, recorders[i])
		dispatch(t, g, Message{Destination: destination, Body: []byte("x")})
	}
	for _, r := range recorders {
		r.next(t)
	}

	g.Close()
	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues after Close, want 0", n)
	}
	waitGoroutines(t, base)
}

func TestCloseWaitsForRunningDeliver(t *testing.T) {
	g := NewGateway(Options{})
	b := newBlocker()
	subscribe(t, g, "", "/orders", b)

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("a")})
	b.waitEntered(t)
	dispatch(t, g, Message{Destination: "/orders", Body: []byte("b")})

	closed := make(chan struct{})
	go func() {
		g.Close()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("Close returned while Deliver was running")
	case <-time.After(50 * time.Millisecond):
	}

	close(b.release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after Deliver did")
	}

	// a was being delivered, so it arrives; b was still queued, so Close dropped it.
	if got := <-b.got; string(got.Body) != "a" {
		t.Fatalf("got %q, want %q", got.Body, "a")
	}
	select {
	case m := <-b.got:
		t.Fatalf("got %q after Close", m.Body)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestCloseWaitsForDeliverOfCancelledSubscription(t *testing.T) {
	g := NewGateway(Options{})
	b := newBlocker()
	sub := subscribe(t, g, "", "/orders", b)

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("a")})
	b.waitEntered(t)
	sub.Cancel() // the last one, so the queue is gone, but its Deliver still runs

	closed := make(chan struct{})
	go func() {
		g.Close()
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("Close returned while Deliver was running")
	case <-time.After(50 * time.Millisecond):
	}

	close(b.release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after Deliver did")
	}
}

func TestSubscribeAfterClose(t *testing.T) {
	g := NewGateway(Options{})
	g.Close()

	sub, err := g.Subscribe("", "/orders", newRecorder())
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe after Close = %v, want ErrClosed", err)
	}
	if sub != nil {
		t.Fatal("Subscribe after Close returned a subscription")
	}
}

func TestDispatchAfterClose(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	g.Close()

	err := g.Dispatch(Message{Destination: "/orders", Body: []byte("a")})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Dispatch after Close = %v, want ErrClosed", err)
	}
	r.none(t)
}

func TestCancelAndCloseAfterClose(t *testing.T) {
	g := NewGateway(Options{})
	sub := subscribe(t, g, "", "/orders", newRecorder())
	g.Close()

	// Neither does anything, and neither panics.
	sub.Cancel()
	g.Close()
}
