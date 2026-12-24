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
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The tests in a synctest bubble run on a clock that moves only while every goroutine
// waits, so they take no real time.

func TestIdlePatternQueueGoesAndComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{})
		defer g.Close()
		r := newRecorder()
		sub := subscribe(t, g, "", "/orders/*", r)
		dispatch(t, g, Message{Destination: "/orders/a"})
		dispatch(t, g, Message{Destination: "/orders/b"})

		time.Sleep(defaultIdleTimeout - time.Second)
		synctest.Wait()
		if n := queueCount(g); n != 2 {
			t.Fatalf("%d queues before the timeout, want 2", n)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if n := queueCount(g); n != 0 {
			t.Fatalf("%d queues after the timeout, want none", n)
		}
		if n := len(sub.queues); n != 0 {
			t.Fatalf("the subscription still holds %d queues", n)
		}
		if len(g.paths.root.children) != 0 {
			t.Fatal("the tree of queues still holds something")
		}

		r.next(t)
		r.next(t)
		dispatch(t, g, Message{Destination: "/orders/a", Body: []byte("again")})
		if m := r.next(t); string(m.Body) != "again" {
			t.Fatalf("got %q, want the message sent after the queue went", m.Body)
		}
		if n := queueCount(g); n != 1 {
			t.Fatalf("%d queues, want a new one", n)
		}
		sub.Cancel()
		if n := queueCount(g); n != 0 {
			t.Fatalf("%d queues after the pattern was cancelled, want none", n)
		}
	})
}

func TestMessageKeepsAPatternQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{IdleTimeout: 10 * time.Second})
		defer g.Close()
		subscribe(t, g, "", "/orders/*", newRecorder())

		for range 5 {
			dispatch(t, g, Message{Destination: "/orders/a"})
			time.Sleep(9 * time.Second)
			synctest.Wait()
			if n := queueCount(g); n != 1 {
				t.Fatalf("%d queues 9s after a message, want 1", n)
			}
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if n := queueCount(g); n != 0 {
			t.Fatalf("%d queues 11s after the last message, want none", n)
		}
	})
}

func TestSubscriberOfTheDestinationKeepsItsQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{IdleTimeout: 10 * time.Second})
		defer g.Close()
		subscribe(t, g, "", "/orders/*", newRecorder())
		exact := subscribe(t, g, "", "/orders/a", newRecorder())

		time.Sleep(time.Hour)
		synctest.Wait()
		if n := queueCount(g); n != 1 {
			t.Fatalf("%d queues, want the one with a subscriber of its own", n)
		}

		exact.Cancel()
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if n := queueCount(g); n != 0 {
			t.Fatalf("%d queues once only the pattern is left, want none", n)
		}
	})
}

func TestIdleTimeoutCanBeTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{IdleTimeout: -1})
		defer g.Close()
		r := newRecorder()
		subscribe(t, g, "", "/orders/*", r)
		dispatch(t, g, Message{Destination: "/orders/a"})

		time.Sleep(24 * time.Hour)
		synctest.Wait()
		if n := queueCount(g); n != 1 {
			t.Fatalf("%d queues, want the one the pattern holds", n)
		}
		dispatch(t, g, Message{Destination: "/orders/a"})
		r.next(t)
		r.next(t)
	})
}

func TestPatternSendAfterTheQueueWentReachesNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{IdleTimeout: 10 * time.Second})
		defer g.Close()
		subscribe(t, g, "", "/orders/*", newRecorder())
		dispatch(t, g, Message{Destination: "/orders/a"})
		time.Sleep(11 * time.Second)
		synctest.Wait()

		f, err := g.DispatchFanout(Message{Destination: "/orders/*"}, 0)
		if f != (Fanout{}) || err != nil {
			t.Fatalf("DispatchFanout returned %+v, %v; want no queue and no error", f, err)
		}
		if n := g.Stats().Dropped; n != 1 {
			t.Fatalf("%d messages counted as dropped, want 1", n)
		}
	})
}

// A pattern SEND can find a queue that closes before the push. It counts as no queue, not as
// one that refused the message.
func TestPatternSendSkipsAQueueThatIsGone(t *testing.T) {
	g := NewGateway(Options{IdleTimeout: -1})
	defer g.Close()
	r := newRecorder()
	subscribe(t, g, "", "/orders/*", r)
	dispatch(t, g, Message{Destination: "/orders/a"})
	dispatch(t, g, Message{Destination: "/orders/b"})
	r.next(t)
	r.next(t)

	// Closed but still in the Gateway, as the search would have found it. Its goroutine
	// gives the message back just after Deliver returns, so the close may need another try.
	q := g.queues[route{DefaultGroup, "/orders/a"}]
	for !q.closeIdle() {
		time.Sleep(time.Millisecond)
	}
	f, err := g.DispatchFanout(Message{Destination: "/orders/*"}, 0)
	if f != (Fanout{Queued: 1}) || err != nil {
		t.Fatalf("DispatchFanout returned %+v, %v; want one queue and no error", f, err)
	}
	if m := r.next(t); m.Destination != "/orders/b" {
		t.Fatalf("got a message for %s, want /orders/b", m.Destination)
	}
	g.forgetLocked(q) // so Close does not close it again
}

// A queue that holds a message is not idle, even when its timer runs out before its
// goroutine sees the message.
func TestQueueWithAMessageIsNotIdle(t *testing.T) {
	g := NewGateway(Options{})
	q := newQueue(route{DefaultGroup, "/orders/a"}, Policy{}, time.Minute, &g.counts)
	if _, err := q.push(Message{}, false); err != nil {
		t.Fatal(err)
	}
	if q.closeIdle() {
		t.Fatal("closed a queue with a message in it")
	}
	q.purge()
	if !q.closeIdle() {
		t.Fatal("did not close an empty queue")
	}
	if _, err := q.push(Message{}, false); err != errQueueGone {
		t.Fatalf("push to the closed queue returned %v, want errQueueGone", err)
	}
	if q.closeIdle() {
		t.Fatal("closed the queue twice")
	}
}

// ordered is a Subscriber that checks that the numbers of each destination come in order
// and none is missing.
type ordered struct {
	mu   sync.Mutex
	next map[string]uint64
	bad  string
}

func (o *ordered) Deliver(m Message) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := binary.BigEndian.Uint64(m.Body)
	if want := o.next[m.Destination]; n != want && o.bad == "" {
		o.bad = fmt.Sprintf("%s got message %d, want %d", m.Destination, n, want)
	}
	o.next[m.Destination] = n + 1
	return true
}

// Queues that go all the time lose no message and mix up no order. The timeout is so short
// that queues go between two messages, and between finding a queue and the push.
func TestIdleQueuesLoseNothingWhileInUse(t *testing.T) {
	g := NewGateway(Options{IdleTimeout: time.Microsecond})
	o := &ordered{next: make(map[string]uint64)}
	subscribe(t, g, "", "/orders/*", o)

	const senders, messages = 8, 20_000
	stop := make(chan struct{})
	var others sync.WaitGroup
	// Subscriptions that come and go join and leave the same queues meanwhile.
	for _, destination := range []string{"/**", "/orders/0", "/orders/*"} {
		others.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				subscribe(t, g, "", destination, skipper{}).Cancel()
				_, _ = g.DispatchFanout(Message{Destination: "/payments/*"}, 0)
			}
		})
	}

	var wg sync.WaitGroup
	for i := range senders {
		wg.Go(func() {
			destination := fmt.Sprintf("/orders/%d", i)
			for n := range uint64(messages) {
				f, err := g.DispatchFanout(Message{Destination: destination, Body: binary.BigEndian.AppendUint64(nil, n)}, 0)
				if err != nil || f.Queued != 1 {
					t.Errorf("DispatchFanout returned %+v, %v; want one queue", f, err)
					return
				}
				if n%16 == 0 {
					time.Sleep(time.Microsecond) // long enough for the queue to go
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	others.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for queueCount(g) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := queueCount(g); n != 0 {
		t.Fatalf("%d queues are left once nothing is sent, want none", n)
	}
	g.Close()

	if o.bad != "" {
		t.Fatal(o.bad)
	}
	for i := range senders {
		if n := o.next[fmt.Sprintf("/orders/%d", i)]; n != messages {
			t.Errorf("/orders/%d got %d messages, want %d", i, n, messages)
		}
	}
}
