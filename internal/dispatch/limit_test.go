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
	"testing"
	"time"
)

// stepper is a Subscriber that holds each message until the test lets that one go, so a
// test can drain a queue one message at a time.
type stepper struct {
	entered chan Message  // gets each message as Deliver starts on it
	step    chan struct{} // each value lets one Deliver return
}

func newStepper(t *testing.T) *stepper {
	s := &stepper{entered: make(chan Message, 128), step: make(chan struct{})}
	// Lets every Deliver still waiting return, so no goroutine outlives the test.
	t.Cleanup(func() { close(s.step) })
	return s
}

func (s *stepper) Deliver(m Message) bool {
	s.entered <- m
	<-s.step
	return true
}

// waitEntered waits until Deliver has started on m.
func (s *stepper) waitEntered(t *testing.T, m Message) {
	t.Helper()

	select {
	case got := <-s.entered:
		if string(got.Body) != string(m.Body) {
			t.Fatalf("Deliver started on %q, want %q", got.Body, m.Body)
		}
	case <-time.After(time.Second):
		t.Fatalf("Deliver did not start on %q", m.Body)
	}
}

// next lets the Deliver that is running return.
func (s *stepper) next() { s.step <- struct{}{} }

// sized returns a message to /orders whose body is n bytes, starting with name.
func sized(name string, n int) Message {
	body := make([]byte, n)
	copy(body, name)
	return Message{Destination: "/orders", Body: body}
}

func wantDispatchError(t *testing.T, g *Gateway, m Message, want error) {
	t.Helper()

	if err := g.Dispatch(m); !errors.Is(err, want) {
		t.Fatalf("Dispatch(%d bytes) = %v, want %v", len(m.Body), err, want)
	}
}

func TestNoLimitByDefault(t *testing.T) {
	g := NewGateway(Options{})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	// The bodies share one array, so 100 MiB is dispatched without using it.
	big := sized("big", 1<<20)
	for range 100 {
		dispatch(t, g, big)
	}
}

func TestDispatchRejectsMessageLargerThanLimit(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})

	// Too large is about the message alone, so it is refused even with no subscriber.
	wantDispatchError(t, g, sized("a", 101), ErrMessageTooLarge)

	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	wantDispatchError(t, g, sized("b", 101), ErrMessageTooLarge)

	dispatch(t, g, sized("c", 100))
	if got := r.next(t); len(got.Body) != 100 {
		t.Fatalf("got %d bytes, want 100", len(got.Body))
	}
	r.none(t)
}

func TestHeadersCountTowardTheLimit(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	m := sized("a", 90)
	m.Headers = []Header{{"trace", "123456"}} // 101 bytes
	wantDispatchError(t, g, m, ErrMessageTooLarge)

	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)
	wantDispatchError(t, g, m, ErrMessageTooLarge)

	m.Headers[0].Value = "12345"
	dispatch(t, g, m)
	s.waitEntered(t, m)
	if q := queuesOf(t, g); len(q) != 1 || q[0].PendingBytes != 100 {
		t.Errorf("Queues = %+v, want one of 100 bytes", q)
	}
	s.next()
	eventually(t, "the queue draining", func() bool { return queuesOf(t, g)[0].PendingBytes == 0 })
}

func TestFullQueueRefusesUntilItDrainsToResume(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	// A message counts until every subscriber has it, so a counts while it is delivered.
	a := sized("a", 30)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	dispatch(t, g, sized("b", 30))
	dispatch(t, g, sized("c", 30)) // 90 bytes

	wantDispatchError(t, g, sized("d", 20), ErrQueueFull) // 110 would be over 100
	wantDispatchError(t, g, sized("e", 1), ErrQueueFull)  // fits, but the queue is full

	s.next() // a is delivered: 60 bytes, still over 50
	s.waitEntered(t, sized("b", 30))
	wantDispatchError(t, g, sized("e", 1), ErrQueueFull)

	s.next() // b is delivered: 30 bytes
	s.waitEntered(t, sized("c", 30))
	dispatch(t, g, sized("e", 1))
}

func TestQueueAtOrBelowResumeRefusesOnlyWhatDoesNotFit(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 75})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	a := sized("a", 70)
	dispatch(t, g, a)
	s.waitEntered(t, a)

	// A queue holding no more than ResumePendingBytes does not turn full.
	wantDispatchError(t, g, sized("b", 40), ErrQueueFull)
	dispatch(t, g, sized("c", 5))
}

func TestResumeDefaultsToThreeQuartersOfLimit(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	a := sized("a", 10)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	dispatch(t, g, sized("b", 30))
	dispatch(t, g, sized("c", 30))
	dispatch(t, g, sized("d", 30)) // 100 bytes, exactly the limit
	wantDispatchError(t, g, sized("e", 1), ErrQueueFull)

	s.next() // 90 bytes, over 75
	s.waitEntered(t, sized("b", 30))
	wantDispatchError(t, g, sized("e", 1), ErrQueueFull)

	s.next() // 60 bytes
	s.waitEntered(t, sized("c", 30))
	dispatch(t, g, sized("e", 1))
}

func TestFullQueueDoesNotHoldOthers(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)
	other := newRecorder()
	subscribe(t, g, "", "/payments", other)

	a := sized("a", 100)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	wantDispatchError(t, g, sized("b", 1), ErrQueueFull)

	dispatch(t, g, Message{Destination: "/payments", Body: make([]byte, 100)})
	other.next(t)
}

func TestQueueAfterLastCancelStartsEmpty(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	s := newStepper(t)
	sub := subscribe(t, g, "", "/orders", s)

	a := sized("a", 100)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	wantDispatchError(t, g, sized("b", 1), ErrQueueFull)

	sub.Cancel()
	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	dispatch(t, g, sized("c", 100))
	r.next(t)
}
