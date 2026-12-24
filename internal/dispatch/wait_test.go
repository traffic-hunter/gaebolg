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
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The tests in a synctest bubble run on a clock that moves only while every goroutine
// waits, so they measure a wait exactly and take no time.

// waiting is a DispatchFanout that runs in a goroutine of its own.
type waiting struct {
	done   chan struct{}
	fanout Fanout
	err    error
	took   time.Duration
}

func dispatchWaiting(g *Gateway, m Message, wait time.Duration) *waiting {
	w := &waiting{done: make(chan struct{})}
	go func() {
		defer close(w.done)
		start := time.Now()
		w.fanout, w.err = g.DispatchFanout(m, wait)
		w.took = time.Since(start)
	}()
	return w
}

// fullGateway returns a Gateway whose queue of /orders holds 100 bytes, all it can, in one
// message that its subscriber has started on.
func fullGateway(t *testing.T) (*Gateway, *Subscription, *stepper) {
	t.Helper()

	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	t.Cleanup(g.Close)
	s := newStepper(t)
	sub := subscribe(t, g, "", "/orders", s)
	a := sized("a", 100)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	return g, sub, s
}

func TestFullQueueWaitsForRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, _, s := fullGateway(t)
		w := dispatchWaiting(g, sized("b", 10), time.Second)

		time.Sleep(900 * time.Millisecond)
		synctest.Wait()
		select {
		case <-w.done:
			t.Fatalf("DispatchFanout returned %+v, %v while the queue was full", w.fanout, w.err)
		default:
		}

		s.next()
		<-w.done
		if w.err != nil || w.fanout != (Fanout{Queued: 1}) || w.took != 900*time.Millisecond {
			t.Errorf("got %+v, %v after %v; want {Queued:1}, nil as soon as there was room", w.fanout, w.err, w.took)
		}
		s.waitEntered(t, sized("b", 10))
		if n := g.Stats().RefusedFull; n != 0 {
			t.Errorf("counted %d messages refused, want 0", n)
		}
	})
}

func TestFullQueueRefusesAfterTheWait(t *testing.T) {
	for _, wait := range []time.Duration{0, time.Second} {
		synctest.Test(t, func(t *testing.T) {
			g, _, _ := fullGateway(t)
			w := dispatchWaiting(g, sized("b", 10), wait)
			<-w.done
			if !errors.Is(w.err, ErrQueueFull) || w.fanout != (Fanout{Refused: 1}) || w.took != wait {
				t.Errorf("got %+v, %v after %v; want {Refused:1}, ErrQueueFull after %v", w.fanout, w.err, w.took, wait)
			}
			if n := g.Stats().RefusedFull; n != 1 {
				t.Errorf("counted %d messages refused, want 1", n)
			}
		})
	}
}

// A pause can last for hours, and a message over the limit never fits.
func TestOnlyAFullQueueWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, _, _ := fullGateway(t)
		w := dispatchWaiting(g, sized("b", 101), time.Second)
		<-w.done
		if !errors.Is(w.err, ErrMessageTooLarge) || w.took != 0 {
			t.Errorf("a large message: got %v after %v, want ErrMessageTooLarge at once", w.err, w.took)
		}

		setPolicy(t, g, "/orders", pause)
		w = dispatchWaiting(g, sized("b", 10), time.Second)
		<-w.done
		if !errors.Is(w.err, ErrPaused) || w.took != 0 {
			t.Errorf("a paused queue: got %v after %v, want ErrPaused at once", w.err, w.took)
		}
	})
}

func TestWaitEndsWhenTheQueueChanges(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *Gateway, *Subscription, *stepper)
		want   error
		fanout Fanout
	}{
		{"a higher limit", func(t *testing.T, g *Gateway, _ *Subscription, _ *stepper) {
			setPolicy(t, g, "/orders", limit(200, 150))
		}, nil, Fanout{Queued: 1}},
		{"a lower limit", func(t *testing.T, g *Gateway, _ *Subscription, _ *stepper) {
			setPolicy(t, g, "/orders", limit(5, 1))
		}, ErrMessageTooLarge, Fanout{Refused: 1}},
		{"a pause", func(t *testing.T, g *Gateway, _ *Subscription, _ *stepper) {
			setPolicy(t, g, "/orders", pause)
		}, ErrPaused, Fanout{Refused: 1}},
		{"the last subscriber leaving", func(_ *testing.T, _ *Gateway, sub *Subscription, _ *stepper) {
			sub.Cancel()
		}, nil, Fanout{}},
		{"the gateway closing", func(_ *testing.T, g *Gateway, _ *Subscription, s *stepper) {
			go g.Close()
			synctest.Wait()
			s.next() // Close waits for the Deliver that is running
		}, ErrClosed, Fanout{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, sub, s := fullGateway(t)
				w := dispatchWaiting(g, sized("b", 10), time.Second)
				synctest.Wait()
				tt.change(t, g, sub, s)
				<-w.done
				if !errors.Is(w.err, tt.want) || w.fanout != tt.fanout || w.took != 0 {
					t.Errorf("got %+v, %v after %v; want %+v, %v at once", w.fanout, w.err, w.took, tt.fanout, tt.want)
				}
			})
		})
	}
}

func TestPurgeEndsTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
		t.Cleanup(g.Close)
		s := newStepper(t)
		subscribe(t, g, "", "/orders", s)
		a := sized("a", 10)
		dispatch(t, g, a)
		s.waitEntered(t, a)
		dispatch(t, g, sized("b", 90))

		w := dispatchWaiting(g, sized("c", 20), time.Second)
		synctest.Wait()
		if _, _, err := g.Purge("", "/orders"); err != nil {
			t.Fatal(err)
		}
		<-w.done
		if w.err != nil || w.took != 0 {
			t.Errorf("got %v after %v, want nil at once", w.err, w.took)
		}
	})
}

// A pattern reaches the queues with room at once and waits only once for all the others.
func TestPatternWaitsOnceForEveryFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
		t.Cleanup(g.Close)
		var steppers []*stepper
		for _, destination := range []string{"/orders/a", "/orders/b", "/orders/c"} {
			s := newStepper(t)
			steppers = append(steppers, s)
			subscribe(t, g, "", destination, s)
			m := sized("full", 100)
			m.Destination = destination
			dispatch(t, g, m)
			s.waitEntered(t, m)
		}
		open := newRecorder()
		subscribe(t, g, "", "/orders/d", open)

		m := sized("m", 10)
		m.Destination = "/orders/*"
		w := dispatchWaiting(g, m, time.Second)
		synctest.Wait()
		select {
		case got := <-open.got:
			if got.Destination != "/orders/d" {
				t.Errorf("the message names %s, want /orders/d", got.Destination)
			}
		default:
			t.Error("the queue with room did not get the message at once")
		}

		time.Sleep(400 * time.Millisecond)
		steppers[1].next()
		<-w.done
		if w.err != nil || w.fanout != (Fanout{Queued: 2, Refused: 2}) || w.took != time.Second {
			t.Errorf("got %+v, %v after %v; want {Queued:2 Refused:2}, nil after 1s", w.fanout, w.err, w.took)
		}
	})
}

// Senders that wait lose nothing while the queue drains, however many they are.
func TestManySendersWaitForOneQueue(t *testing.T) {
	const senders, each = 20, 50
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	defer g.Close()
	r := newRecorderSize(senders * each)
	subscribe(t, g, "", "/orders", r)

	var wg sync.WaitGroup
	for range senders {
		wg.Go(func() {
			for range each {
				if _, err := g.DispatchFanout(sized("m", 40), 10*time.Second); err != nil {
					t.Errorf("DispatchFanout returned %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	for range senders * each {
		r.next(t)
	}
	r.none(t)
}
