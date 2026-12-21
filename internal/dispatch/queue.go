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
	"slices"
	"sync"
)

// queue holds the messages dispatched to one route and delivers them in order from a
// goroutine of its own, so a slow subscriber holds up only its own destination. It lives
// while the route has subscribers.
type queue struct {
	r      route
	counts *counters // of the Gateway

	mu           sync.Mutex // guards the fields below
	paused       bool
	maxBytes     int // 0 is no limit
	resumeBytes  int
	pending      []Message
	messages     int  // messages not yet given to every subscriber
	pendingBytes int  // Body bytes of those messages
	full         bool // refusing messages until pendingBytes falls to resumeBytes
	// Replaced on every change and never changed in place, so run can go through the
	// slice it read after it lets go of mu.
	subs   []*Subscription
	closed bool

	wake chan struct{} // one slot; wakes run
	done chan struct{} // closed by close
}

func newQueue(r route, p Policy, counts *counters) *queue {
	return &queue{
		r:           r,
		counts:      counts,
		paused:      p.Paused,
		maxBytes:    p.MaxPendingBytes,
		resumeBytes: p.ResumePendingBytes,
		wake:        make(chan struct{}, 1),
		done:        make(chan struct{}),
	}
}

// push adds m to the queue, or returns ErrMessageTooLarge, ErrPaused or ErrQueueFull. A
// queue that is closed drops m: its last subscriber is gone.
func (q *queue) push(m Message) error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		q.counts.dropped.Add(1)
		return nil
	}
	if q.maxBytes > 0 && len(m.Body) > q.maxBytes {
		q.mu.Unlock()
		return ErrMessageTooLarge
	}
	if q.paused {
		q.mu.Unlock()
		return ErrPaused
	}
	if q.maxBytes > 0 && (q.full || q.pendingBytes+len(m.Body) > q.maxBytes) {
		// A queue that already holds no more than resumeBytes refuses only m and does not
		// turn full.
		q.full = q.pendingBytes > q.resumeBytes
		q.mu.Unlock()
		return ErrQueueFull
	}
	q.pending = append(q.pending, m)
	q.messages++
	q.pendingBytes += len(m.Body)
	q.mu.Unlock()
	q.counts.queued.Add(1)

	// Leave one wake-up signal; if one is already waiting, that is enough.
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil
}

// release gives back the n bytes of a message every subscriber now has.
func (q *queue) release(n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.messages--
	q.pendingBytes -= n
	if q.full && q.pendingBytes <= q.resumeBytes {
		q.full = false
	}
}

// policy returns the policy the queue runs by.
func (q *queue) policy() Policy {
	q.mu.Lock()
	defer q.mu.Unlock()
	return Policy{Paused: q.paused, MaxPendingBytes: q.maxBytes, ResumePendingBytes: q.resumeBytes}
}

// setPolicy has the queue run by p from now on. Over the new limit the queue is full, and
// at or below the new resume it is not.
func (q *queue) setPolicy(p Policy) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.paused, q.maxBytes, q.resumeBytes = p.Paused, p.MaxPendingBytes, p.ResumePendingBytes
	switch {
	case q.maxBytes == 0 || q.pendingBytes <= q.resumeBytes:
		q.full = false
	case q.pendingBytes > q.maxBytes:
		q.full = true
	}
}

// purge drops the messages run has not taken up yet and returns how many it dropped and
// their Body bytes.
func (q *queue) purge() (messages, bytes int) {
	q.mu.Lock()
	for _, m := range q.pending {
		bytes += len(m.Body)
	}
	messages = len(q.pending)
	q.pending = nil
	q.messages -= messages
	q.pendingBytes -= bytes
	if q.full && q.pendingBytes <= q.resumeBytes {
		q.full = false
	}
	q.mu.Unlock()

	q.counts.purged.Add(uint64(messages))
	return messages, bytes
}

// add adds sub to the subscribers.
func (q *queue) add(sub *Subscription) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.subs = append(slices.Clone(q.subs), sub)
}

// remove takes sub out of the subscribers and returns how many are left.
func (q *queue) remove(sub *Subscription) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	if i := slices.Index(q.subs, sub); i >= 0 {
		q.subs = slices.Delete(slices.Clone(q.subs), i, i+1)
	}
	return len(q.subs)
}

// close drops the messages not yet delivered and ends run without waiting for it. It must
// be called once.
func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.pending = nil
	q.mu.Unlock()

	close(q.done)
}

// run delivers the queued messages until the queue is closed.
func (q *queue) run() {
	for {
		select {
		case <-q.done:
			return
		case <-q.wake:
		}

		q.mu.Lock()
		batch := q.pending
		q.pending = nil
		subs := q.subs
		q.mu.Unlock()

		for _, m := range batch {
			for _, sub := range subs {
				// A closed queue starts no Deliver, even for the rest of its batch.
				select {
				case <-q.done:
					return
				default:
				}
				// A subscription cancelled since subs was read gets nothing more.
				if sub.cancelled.Load() {
					continue
				}
				if sub.s.Deliver(m) {
					q.counts.delivered.Add(1)
				} else {
					q.counts.skipped.Add(1)
				}
			}
			q.release(len(m.Body))
		}
	}
}

// stats returns what the queue holds now.
func (q *queue) stats() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return QueueStats{
		Group:              q.r.group,
		Destination:        q.r.destination,
		Subscribers:        len(q.subs),
		Messages:           q.messages,
		PendingBytes:       q.pendingBytes,
		MaxPendingBytes:    q.maxBytes,
		ResumePendingBytes: q.resumeBytes,
		Full:               q.full,
		Paused:             q.paused,
	}
}
