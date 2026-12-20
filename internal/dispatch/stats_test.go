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
	"reflect"
	"testing"
	"time"
)

// eventually waits for cond, since delivery runs on a goroutine of its own.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStats(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 10})
	t.Cleanup(g.Close)

	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	subscribe(t, g, "", "/orders", skipper{})
	dispatch(t, g, Message{Destination: "/orders", Body: []byte("a")})
	r.next(t)
	dispatch(t, g, Message{Destination: "/nobody", Body: []byte("b")})
	wantDispatchError(t, g, sized("big", 11), ErrMessageTooLarge)

	s := newStepper(t)
	subscribe(t, g, "", "/slow", s)
	first := Message{Destination: "/slow", Body: []byte("123456")}
	dispatch(t, g, first)
	s.waitEntered(t, first)
	wantDispatchError(t, g, Message{Destination: "/slow", Body: []byte("789012")}, ErrQueueFull)

	if err := g.Dispatch(Message{Destination: "no slash"}); err == nil {
		t.Fatal("Dispatch to an invalid destination: got no error")
	}

	want := Stats{
		Received:        5,
		Queued:          2,
		Dropped:         1,
		RefusedFull:     1,
		RefusedTooLarge: 1,
		Delivered:       1,
		Skipped:         1,
	}
	eventually(t, "the counts", func() bool { return g.Stats() == want })

	s.next()
	g.Close()
	wantDispatchError(t, g, Message{Destination: "/orders"}, ErrClosed)
	if got := g.Stats(); got.RefusedClosed != 1 || got.Received != 6 {
		t.Errorf("after Close: %+v, want one more received and refused as closed", got)
	}
}

func TestQueues(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 10, ResumePendingBytes: 4})
	t.Cleanup(g.Close)

	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)
	subscribe(t, g, "", "/orders", newRecorder())
	subscribe(t, g, "b-team", "/alerts", newRecorder())
	cancelled := subscribe(t, g, "", "/gone", newRecorder())
	cancelled.Cancel()

	held := Message{Destination: "/orders", Body: []byte("1234")}
	dispatch(t, g, held)
	s.waitEntered(t, held)
	dispatch(t, g, Message{Destination: "/orders", Body: []byte("5678")})
	wantDispatchError(t, g, Message{Destination: "/orders", Body: []byte("901")}, ErrQueueFull)

	got, err := g.Queues("")
	if err != nil {
		t.Fatal(err)
	}
	want := []QueueStats{
		{Group: "b-team", Destination: "/alerts", Subscribers: 1, MaxPendingBytes: 10, ResumePendingBytes: 4},
		{Group: DefaultGroup, Destination: "/orders", Subscribers: 2, Messages: 2, PendingBytes: 8,
			MaxPendingBytes: 10, ResumePendingBytes: 4, Full: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Queues(\"\"):\ngot  %+v\nwant %+v", got, want)
	}

	got, err = g.Queues("b-team")
	if err != nil || len(got) != 1 || got[0].Destination != "/alerts" {
		t.Errorf("Queues(\"b-team\") = %+v, %v; want /alerts alone", got, err)
	}
	if got, err := g.Queues("nobody"); err != nil || len(got) != 0 {
		t.Errorf("Queues(\"nobody\") = %+v, %v; want none", got, err)
	}
	if _, err := g.Queues("not a group!"); !errors.Is(err, ErrInvalidGroup) {
		t.Errorf("Queues of an invalid group: got %v, want ErrInvalidGroup", err)
	}

	s.next()
	s.next()
	eventually(t, "the queue draining", func() bool {
		q, _ := g.Queues(DefaultGroup)
		return len(q) == 1 && q[0].Messages == 0 && q[0].PendingBytes == 0 && !q[0].Full
	})
}

// A queue counts its messages and bytes even when it has no limit.
func TestQueuesWithoutLimit(t *testing.T) {
	g := NewGateway(Options{})
	t.Cleanup(g.Close)

	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)
	held := Message{Destination: "/orders", Body: []byte("1234")}
	dispatch(t, g, held)
	s.waitEntered(t, held)

	got, err := g.Queues("")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Messages != 1 || got[0].PendingBytes != 4 || got[0].MaxPendingBytes != 0 {
		t.Errorf("Queues = %+v, want one message of 4 bytes and no limit", got)
	}
	s.next()
}
