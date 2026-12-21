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
	"time"
)

// recorder is a Subscriber that keeps what it is given. Like a real subscriber it never
// blocks: when its buffer is full it skips the message.
type recorder struct {
	got chan Message
}

func newRecorder() *recorder {
	return newRecorderSize(64)
}

func newRecorderSize(n int) *recorder {
	return &recorder{got: make(chan Message, n)}
}

func (r *recorder) Deliver(m Message) bool {
	select {
	case r.got <- m:
		return true
	default:
		return false
	}
}

// next returns the next message r was given. It waits, so the test also holds once
// delivery runs on a goroutine of its own.
func (r *recorder) next(t *testing.T) Message {
	t.Helper()

	select {
	case m := <-r.got:
		return m
	case <-time.After(time.Second):
		t.Fatal("no message was delivered")
		return Message{}
	}
}

// none checks that r was given nothing.
func (r *recorder) none(t *testing.T) {
	t.Helper()

	select {
	case m := <-r.got:
		t.Fatalf("got %+v, want no message", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// skipper is a Subscriber that cannot take anything, as a slow client cannot.
type skipper struct{}

func (skipper) Deliver(Message) bool { return false }

func subscribe(t *testing.T, g *Gateway, group, destination string, s Subscriber) *Subscription {
	t.Helper()

	sub, err := g.Subscribe(group, destination, s)
	if err != nil {
		t.Fatalf("Subscribe(%q, %q) returned %v", group, destination, err)
	}
	return sub
}

func dispatch(t *testing.T, g *Gateway, m Message) {
	t.Helper()

	if err := g.Dispatch(m); err != nil {
		t.Fatalf("Dispatch(%+v) returned %v", m, err)
	}
}

func TestDispatchDeliversToSubscriber(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()
	subscribe(t, g, "", "/orders", r)

	dispatch(t, g, Message{Destination: "/orders", ContentType: "text/plain", Body: []byte("hello")})

	m := r.next(t)
	if m.Group != DefaultGroup || m.Destination != "/orders" || m.ContentType != "text/plain" || string(m.Body) != "hello" {
		t.Fatalf("got %+v, want the message sent to /orders in the default group", m)
	}
	r.none(t)
}

func TestDispatchDeliversToEverySubscriber(t *testing.T) {
	g := NewGateway(Options{})
	rs := []*recorder{newRecorder(), newRecorder(), newRecorder()}
	for _, r := range rs {
		subscribe(t, g, "", "/orders", r)
	}

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	for i, r := range rs {
		if m := r.next(t); string(m.Body) != "hello" {
			t.Fatalf("subscriber %d got %q, want hello", i, m.Body)
		}
		r.none(t)
	}
}

func TestDispatchMatchesDestinationExactly(t *testing.T) {
	g := NewGateway(Options{})
	exact := newRecorder()
	subscribe(t, g, "", "/orders", exact)

	others := map[string]*recorder{
		"/orders/created": newRecorder(),
		"/orders/*":       newRecorder(), // one segment below /orders, so not /orders itself
		"/order":          newRecorder(),
	}
	for destination, r := range others {
		subscribe(t, g, "", destination, r)
	}

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	exact.next(t)
	for destination, r := range others {
		t.Run(destination, func(t *testing.T) { r.none(t) })
	}
}

func TestDispatchStaysInItsGroup(t *testing.T) {
	g := NewGateway(Options{})
	byDefault := newRecorder()
	named := newRecorder()
	inA := newRecorder()
	inB := newRecorder()
	subscribe(t, g, "", "/orders", byDefault)
	subscribe(t, g, DefaultGroup, "/orders", named)
	subscribe(t, g, "a", "/orders", inA)
	subscribe(t, g, "b", "/orders", inB)

	dispatch(t, g, Message{Group: "a", Destination: "/orders", Body: []byte("to a")})

	if m := inA.next(t); m.Group != "a" || string(m.Body) != "to a" {
		t.Fatalf("group a got %+v, want the message sent to group a", m)
	}
	byDefault.none(t)
	named.none(t)
	inB.none(t)

	// No group and the default group by name are the same group.
	dispatch(t, g, Message{Destination: "/orders", Body: []byte("to default")})

	for _, r := range []*recorder{byDefault, named} {
		if m := r.next(t); m.Group != DefaultGroup || string(m.Body) != "to default" {
			t.Fatalf("got %+v, want the message sent to the default group", m)
		}
	}
	inA.none(t)
	inB.none(t)
}

func TestDispatchWithoutSubscribers(t *testing.T) {
	g := NewGateway(Options{})

	// A message nobody subscribed to is dropped, and that is not an error.
	dispatch(t, g, Message{Destination: "/nobody", Body: []byte("hello")})

	// It is not kept for a subscriber that comes later.
	r := newRecorder()
	subscribe(t, g, "", "/nobody", r)
	r.none(t)
}

func TestDispatchSkipsSubscriberThatCannotTakeIt(t *testing.T) {
	g := NewGateway(Options{})
	before := newRecorder()
	after := newRecorder()
	subscribe(t, g, "", "/orders", before)
	subscribe(t, g, "", "/orders", skipper{})
	subscribe(t, g, "", "/orders", after)

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	before.next(t)
	after.next(t)
}

func TestCancelStopsDelivery(t *testing.T) {
	g := NewGateway(Options{})
	cancelled := newRecorder()
	kept := newRecorder()
	sub := subscribe(t, g, "", "/orders", cancelled)
	subscribe(t, g, "", "/orders", kept)

	sub.Cancel()
	sub.Cancel() // a second Cancel does nothing

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	kept.next(t)
	cancelled.none(t)
}

func TestCancelOnlyTheSubscriptionItBelongsTo(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()

	// The same subscriber holds two subscriptions, as a client does when it subscribes to
	// one destination under two ids.
	first := subscribe(t, g, "", "/orders", r)
	subscribe(t, g, "", "/orders", r)

	first.Cancel()
	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	r.next(t)
	r.none(t)
}

func TestSubscribeAgainAfterCancel(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()
	subscribe(t, g, "", "/orders", r).Cancel()
	subscribe(t, g, "", "/orders", r)

	dispatch(t, g, Message{Destination: "/orders", Body: []byte("hello")})

	r.next(t)
	r.none(t)
}

func TestSubscribeRejectsInvalidNames(t *testing.T) {
	g := NewGateway(Options{})
	for _, tc := range []struct {
		group, destination string
		want               error
	}{
		{"", "orders", ErrInvalidDestination},
		{"", "", ErrInvalidDestination},
		{"team a", "/orders", ErrInvalidGroup},
	} {
		t.Run(tc.group+" "+tc.destination, func(t *testing.T) {
			sub, err := g.Subscribe(tc.group, tc.destination, newRecorder())
			if !errors.Is(err, tc.want) {
				t.Fatalf("Subscribe(%q, %q) returned %v, want %v", tc.group, tc.destination, err, tc.want)
			}
			if sub != nil {
				t.Fatalf("Subscribe(%q, %q) returned a subscription with its error", tc.group, tc.destination)
			}
		})
	}
}

func TestDispatchRejectsInvalidNames(t *testing.T) {
	g := NewGateway(Options{})
	for _, tc := range []struct {
		group, destination string
		want               error
	}{
		{"", "orders", ErrInvalidDestination},
		{"", "", ErrInvalidDestination},
		{"team a", "/orders", ErrInvalidGroup},
	} {
		t.Run(tc.group+" "+tc.destination, func(t *testing.T) {
			err := g.Dispatch(Message{Group: tc.group, Destination: tc.destination})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Dispatch to %q %q returned %v, want %v", tc.group, tc.destination, err, tc.want)
			}
		})
	}
}

// TestConcurrentUse runs every method from many goroutines at once, as sessions do. Run
// it with -race.
func TestConcurrentUse(t *testing.T) {
	const (
		clients  = 16
		messages = 20
	)
	g := NewGateway(Options{})
	shared := newRecorderSize(clients * messages)
	subscribe(t, g, "", "/shared", shared)

	var wg sync.WaitGroup
	for i := range clients {
		wg.Go(func() {
			destination := fmt.Sprintf("/client-%d", i)
			own := newRecorderSize(messages)
			sub, err := g.Subscribe("", destination, own)
			if err != nil {
				t.Errorf("Subscribe(%q) returned %v", destination, err)
				return
			}
			defer sub.Cancel()

			for range messages {
				if err := g.Dispatch(Message{Destination: destination}); err != nil {
					t.Errorf("Dispatch to %q returned %v", destination, err)
				}
				if err := g.Dispatch(Message{Destination: "/shared"}); err != nil {
					t.Errorf("Dispatch to /shared returned %v", err)
				}
			}
			// next would call t.Fatal, which only the test's own goroutine may call.
			for range messages {
				select {
				case <-own.got:
				case <-time.After(time.Second):
					t.Errorf("%s was not given every message", destination)
					return
				}
			}
		})
	}
	wg.Wait()

	for range clients * messages {
		shared.next(t)
	}
	shared.none(t)
}
