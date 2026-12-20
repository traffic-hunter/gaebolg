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
	"sync"
	"testing"
)

// setPolicy has change run on the policy of destination in the default group and fails
// the test on an error.
func setPolicy(t *testing.T, g *Gateway, destination string, change func(*Policy)) (old, now Policy) {
	t.Helper()

	old, now, err := g.SetPolicy("", destination, func(p *Policy) error {
		change(p)
		return nil
	})
	if err != nil {
		t.Fatalf("SetPolicy(%q) returned %v", destination, err)
	}
	return old, now
}

func pause(p *Policy)  { p.Paused = true }
func resume(p *Policy) { p.Paused = false }

func limit(maxBytes, resumeBytes int) func(*Policy) {
	return func(p *Policy) { p.MaxPendingBytes, p.ResumePendingBytes = maxBytes, resumeBytes }
}

func queuesOf(t *testing.T, g *Gateway) []QueueStats {
	t.Helper()

	queues, err := g.Queues("")
	if err != nil {
		t.Fatal(err)
	}
	return queues
}

func TestPausedDestinationRefusesMessages(t *testing.T) {
	g := NewGateway(Options{})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)
	other := newRecorder()
	subscribe(t, g, "", "/payments", other)

	a := sized("a", 1)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	dispatch(t, g, sized("b", 1))

	setPolicy(t, g, "/orders", pause)
	wantDispatchError(t, g, sized("c", 1), ErrPaused)

	// What the queue took before the pause is still delivered.
	s.next()
	s.waitEntered(t, sized("b", 1))
	s.next()

	// Only the paused destination refuses.
	dispatch(t, g, Message{Destination: "/payments"})
	other.next(t)

	setPolicy(t, g, "/orders", resume)
	d := sized("d", 1)
	dispatch(t, g, d)
	s.waitEntered(t, d)
	s.next()

	if got := g.Stats().RefusedPaused; got != 1 {
		t.Errorf("RefusedPaused is %d, want 1", got)
	}
}

func TestPolicyOutlivesTheQueue(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	sub := subscribe(t, g, "", "/orders", newRecorder())
	setPolicy(t, g, "/orders", func(p *Policy) {
		pause(p)
		limit(10, 5)(p)
	})
	sub.Cancel()

	// A paused destination refuses even with nobody to give the message to, and its own
	// limit decides what is too large.
	wantDispatchError(t, g, sized("a", 11), ErrMessageTooLarge)
	wantDispatchError(t, g, sized("b", 10), ErrPaused)

	want := []QueueStats{{Group: DefaultGroup, Destination: "/orders",
		MaxPendingBytes: 10, ResumePendingBytes: 5, Paused: true, Custom: true}}
	if got := queuesOf(t, g); !reflect.DeepEqual(got, want) {
		t.Errorf("Queues without a subscriber:\ngot  %+v\nwant %+v", got, want)
	}

	// The next queue of the destination is made with its policy.
	subscribe(t, g, "", "/orders", newRecorder())
	want[0].Subscribers = 1
	if got := queuesOf(t, g); !reflect.DeepEqual(got, want) {
		t.Errorf("Queues after a new subscriber:\ngot  %+v\nwant %+v", got, want)
	}
	wantDispatchError(t, g, sized("c", 1), ErrPaused)
}

func TestPolicyOfAnotherGroupIsItsOwn(t *testing.T) {
	g := NewGateway(Options{})
	r := newRecorder()
	subscribe(t, g, "b-team", "/orders", r)

	setPolicy(t, g, "/orders", pause)
	wantDispatchError(t, g, sized("a", 1), ErrPaused)
	dispatch(t, g, Message{Group: "b-team", Destination: "/orders"})
	r.next(t)
}

func TestNewLimitAppliesToTheQueueAtOnce(t *testing.T) {
	g := NewGateway(Options{})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	a := sized("a", 30)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	dispatch(t, g, sized("b", 30)) // 60 bytes

	// Over the new limit, the queue is full until it falls to the new resume.
	setPolicy(t, g, "/orders", limit(50, 20))
	wantDispatchError(t, g, sized("c", 51), ErrMessageTooLarge)
	wantDispatchError(t, g, sized("d", 1), ErrQueueFull)

	s.next() // 30 bytes, still over 20
	s.waitEntered(t, sized("b", 30))
	wantDispatchError(t, g, sized("d", 1), ErrQueueFull)

	s.next()
	eventually(t, "the queue draining", func() bool {
		q := queuesOf(t, g)
		return len(q) == 1 && q[0].PendingBytes == 0 && !q[0].Full
	})
	e := sized("e", 50)
	dispatch(t, g, e)
	s.waitEntered(t, e)
	s.next()
}

func TestHigherLimitLetsAFullQueueTakeMessages(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 10, ResumePendingBytes: 5})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	a := sized("a", 10)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	wantDispatchError(t, g, sized("b", 1), ErrQueueFull)

	// 10 bytes is at or below the new resume of 75.
	setPolicy(t, g, "/orders", limit(100, 0))
	dispatch(t, g, sized("c", 90))
	s.next()
	s.waitEntered(t, sized("c", 90))
	s.next()
}

func TestPolicyStartsFromWhatIsInEffect(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	subscribe(t, g, "", "/orders", newRecorder())
	g.SetOptions(Options{MaxPendingBytes: 200})

	// The queue of /orders keeps the limit it was made with; /payments has no queue, so
	// it would get the options of the Gateway.
	want := Policy{MaxPendingBytes: 100, ResumePendingBytes: 75}
	if old, now := setPolicy(t, g, "/orders", pause); old != want {
		t.Errorf("old policy of /orders is %+v, want %+v", old, want)
	} else if want.Paused = true; now != want {
		t.Errorf("new policy of /orders is %+v, want %+v", now, want)
	}
	want = Policy{MaxPendingBytes: 200, ResumePendingBytes: 150}
	if old, _ := setPolicy(t, g, "/payments", pause); old != want {
		t.Errorf("old policy of /payments is %+v, want %+v", old, want)
	}

	// A policy of its own is what the next change starts from.
	want.Paused = true
	if old, _ := setPolicy(t, g, "/payments", limit(300, 0)); old != want {
		t.Errorf("old policy of /payments after a change is %+v, want %+v", old, want)
	}
}

func TestPolicyLimitsAreReadAsOptionsAre(t *testing.T) {
	cases := []struct {
		maxBytes, resumeBytes int
		want                  Policy
	}{
		{0, 0, Policy{}},
		{-5, 3, Policy{}},
		{100, 0, Policy{MaxPendingBytes: 100, ResumePendingBytes: 75}},
		{100, 50, Policy{MaxPendingBytes: 100, ResumePendingBytes: 50}},
		{100, 100, Policy{MaxPendingBytes: 100, ResumePendingBytes: 75}},
	}
	for _, tc := range cases {
		g := NewGateway(Options{})
		if _, now := setPolicy(t, g, "/orders", limit(tc.maxBytes, tc.resumeBytes)); now != tc.want {
			t.Errorf("limit(%d, %d) is %+v, want %+v", tc.maxBytes, tc.resumeBytes, now, tc.want)
		}
	}
}

func TestFailedChangeChangesNothing(t *testing.T) {
	g := NewGateway(Options{})
	bad := errors.New("bad")
	_, _, err := g.SetPolicy("", "/orders", func(p *Policy) error {
		pause(p)
		return bad
	})
	if !errors.Is(err, bad) {
		t.Fatalf("SetPolicy = %v, want the error of change", err)
	}
	dispatch(t, g, sized("a", 1))
	if got := queuesOf(t, g); len(got) != 0 {
		t.Errorf("Queues = %+v, want none", got)
	}
}

func TestResetGoesBackToTheOptions(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100})
	r := newRecorder()
	subscribe(t, g, "", "/orders", r)
	setPolicy(t, g, "/orders", func(p *Policy) {
		pause(p)
		limit(10, 0)(p)
	})
	g.SetOptions(Options{MaxPendingBytes: 200})

	old, now, err := g.ResetPolicy("", "/orders")
	if err != nil {
		t.Fatal(err)
	}
	if want := (Policy{Paused: true, MaxPendingBytes: 10, ResumePendingBytes: 8}); old != want {
		t.Errorf("old policy is %+v, want %+v", old, want)
	}
	if want := (Policy{MaxPendingBytes: 200, ResumePendingBytes: 150}); now != want {
		t.Errorf("new policy is %+v, want %+v", now, want)
	}

	dispatch(t, g, sized("a", 200))
	r.next(t)
	want := []QueueStats{{Group: DefaultGroup, Destination: "/orders", Subscribers: 1,
		MaxPendingBytes: 200, ResumePendingBytes: 150}}
	if got := queuesOf(t, g); !reflect.DeepEqual(got, want) {
		t.Errorf("Queues after reset:\ngot  %+v\nwant %+v", got, want)
	}
}

func TestResetOfADestinationWithoutAQueue(t *testing.T) {
	g := NewGateway(Options{})
	setPolicy(t, g, "/orders", pause)

	if _, _, err := g.ResetPolicy("", "/orders"); err != nil {
		t.Fatal(err)
	}
	if got := queuesOf(t, g); len(got) != 0 {
		t.Errorf("Queues after reset = %+v, want none", got)
	}
	dispatch(t, g, sized("a", 1))

	// A destination with no policy of its own has nothing to reset.
	if old, now, err := g.ResetPolicy("", "/payments"); err != nil || old != now {
		t.Errorf("ResetPolicy of /payments = %+v, %+v, %v; want no change", old, now, err)
	}
}

func TestPurgeDropsWhatTheQueueHasNotTakenUp(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 100, ResumePendingBytes: 50})
	s := newStepper(t)
	subscribe(t, g, "", "/orders", s)

	a := sized("a", 40)
	dispatch(t, g, a)
	s.waitEntered(t, a)
	dispatch(t, g, sized("b", 30))
	dispatch(t, g, sized("c", 30)) // 100 bytes
	wantDispatchError(t, g, sized("d", 1), ErrQueueFull)

	messages, bytes, err := g.Purge("", "/orders")
	if err != nil || messages != 2 || bytes != 60 {
		t.Fatalf("Purge = %d, %d, %v; want 2 messages of 60 bytes", messages, bytes, err)
	}

	// 40 bytes left is at or below resume, so the queue takes messages again; a is still
	// delivered, and b and c never are.
	e := sized("e", 1)
	dispatch(t, g, e)
	s.next()
	s.waitEntered(t, e)
	s.next()

	if got := g.Stats().Purged; got != 2 {
		t.Errorf("Purged is %d, want 2", got)
	}
	eventually(t, "the queue draining", func() bool {
		q := queuesOf(t, g)
		return len(q) == 1 && q[0].Messages == 0 && q[0].PendingBytes == 0 && !q[0].Full
	})
}

func TestPurgeNeedsAQueue(t *testing.T) {
	g := NewGateway(Options{})
	setPolicy(t, g, "/orders", pause)

	if _, _, err := g.Purge("", "/orders"); !errors.Is(err, ErrNoQueue) {
		t.Errorf("Purge without a subscriber = %v, want ErrNoQueue", err)
	}
	if _, _, err := g.Purge("", "no slash"); !errors.Is(err, ErrInvalidDestination) {
		t.Errorf("Purge of an invalid destination = %v, want ErrInvalidDestination", err)
	}
	if _, _, err := g.SetPolicy("not a group!", "/orders", func(*Policy) error { return nil }); !errors.Is(err, ErrInvalidGroup) {
		t.Errorf("SetPolicy of an invalid group = %v, want ErrInvalidGroup", err)
	}
	if _, _, err := g.ResetPolicy("", "no slash"); !errors.Is(err, ErrInvalidDestination) {
		t.Errorf("ResetPolicy of an invalid destination = %v, want ErrInvalidDestination", err)
	}
}

func TestPoliciesWhileInUse(t *testing.T) {
	g := NewGateway(Options{MaxPendingBytes: 50})
	t.Cleanup(g.Close)

	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			for n := range 200 {
				switch i {
				case 0:
					_, _, _ = g.SetPolicy("", "/orders", func(p *Policy) error {
						p.Paused = n%3 == 0
						p.MaxPendingBytes = n % 70
						return nil
					})
				case 1:
					_, _, _ = g.ResetPolicy("", "/orders")
				case 2:
					_, _, _ = g.Purge("", "/orders")
				case 3:
					sub, err := g.Subscribe("", "/orders", newRecorderSize(1000))
					if err == nil {
						sub.Cancel()
					}
				case 4:
					_ = g.Dispatch(Message{Destination: "/orders", Body: make([]byte, n%60)})
				case 5:
					_, _ = g.Queues("")
				}
			}
		})
	}
	wg.Wait()
}
