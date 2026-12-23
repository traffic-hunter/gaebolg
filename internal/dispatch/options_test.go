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
	"sync"
	"testing"
	"time"
)

func TestOptionsAreTheOnesInEffect(t *testing.T) {
	cases := []struct {
		opts Options
		want Options
	}{
		{Options{}, Options{IdleTimeout: time.Minute}},
		{Options{MaxPendingBytes: 100}, Options{MaxPendingBytes: 100, ResumePendingBytes: 75, IdleTimeout: time.Minute}},
		{Options{MaxPendingBytes: 100, ResumePendingBytes: 50}, Options{MaxPendingBytes: 100, ResumePendingBytes: 50, IdleTimeout: time.Minute}},
		{Options{MaxPendingBytes: 100, ResumePendingBytes: 100}, Options{MaxPendingBytes: 100, ResumePendingBytes: 75, IdleTimeout: time.Minute}},
		{Options{MaxPendingBytes: 1}, Options{MaxPendingBytes: 1, ResumePendingBytes: 0, IdleTimeout: time.Minute}},
		{Options{MaxPendingBytes: -5, ResumePendingBytes: 3}, Options{IdleTimeout: time.Minute}},
		{Options{IdleTimeout: time.Second}, Options{IdleTimeout: time.Second}},
		{Options{IdleTimeout: -1}, Options{IdleTimeout: -1}},
	}
	for _, tc := range cases {
		if got := NewGateway(tc.opts).Options(); got != tc.want {
			t.Errorf("NewGateway(%+v).Options() = %+v, want %+v", tc.opts, got, tc.want)
		}

		// SetOptions reads its argument as NewGateway does.
		g := NewGateway(Options{MaxPendingBytes: 9})
		g.SetOptions(tc.opts)
		if got := g.Options(); got != tc.want {
			t.Errorf("Options() after SetOptions(%+v) = %+v, want %+v", tc.opts, got, tc.want)
		}
	}
}

func TestNewOptionsApplyToNewQueues(t *testing.T) {
	g := NewGateway(Options{})
	subscribe(t, g, "", "/orders", newRecorder())

	g.SetOptions(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	subscribe(t, g, "", "/payments", newRecorder())

	queues, err := g.Queues("")
	if err != nil {
		t.Fatal(err)
	}
	want := []QueueStats{
		{Group: DefaultGroup, Destination: "/orders", Subscribers: 1},
		{Group: DefaultGroup, Destination: "/payments", Subscribers: 1, MaxPendingBytes: 100, ResumePendingBytes: 50},
	}
	if len(queues) != len(want) {
		t.Fatalf("Queues() = %+v, want %+v", queues, want)
	}
	for i := range want {
		if queues[i] != want[i] {
			t.Errorf("queue %d is %+v, want %+v", i, queues[i], want[i])
		}
	}
}

func TestTooLargeIsAboutTheLimitOfTheQueue(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	g.SetOptions(Options{})

	// The queue of /orders keeps the limit it was made with.
	wantDispatchError(t, g, sized("a", 101), ErrMessageTooLarge)

	// /payments has no queue, so the limit of a new one applies: none, and the message is
	// dropped because nobody subscribed.
	dispatch(t, g, Message{Destination: "/payments", Body: make([]byte, 101)})

	g.SetOptions(Options{MaxPendingBytes: 10})
	wantDispatchError(t, g, Message{Destination: "/payments", Body: make([]byte, 11)}, ErrMessageTooLarge)

	// The queue of /orders still takes what fits its own limit.
	dispatch(t, g, sized("b", 100))
	r.next(t)

	if s := g.Stats(); s.RefusedTooLarge != 2 || s.Dropped != 1 {
		t.Errorf("RefusedTooLarge is %d and Dropped %d, want 2 and 1", s.RefusedTooLarge, s.Dropped)
	}
}

func TestSetOptionsWhileInUse(t *testing.T) {
	g := NewGateway(Options{})
	t.Cleanup(g.Close)

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Go(func() {
			for n := range 200 {
				switch i {
				case 0:
					g.SetOptions(Options{MaxPendingBytes: n % 50})
				case 1:
					_ = g.Options()
				case 2:
					sub, err := g.Subscribe("", "/orders", newRecorderSize(1000))
					if err == nil {
						sub.Cancel()
					}
				case 3:
					_ = g.Dispatch(Message{Destination: "/orders", Body: make([]byte, n%60)})
				}
			}
		})
	}
	wg.Wait()
}
