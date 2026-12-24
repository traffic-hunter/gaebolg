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
	"slices"
	"sync"
	"time"
)

// errQueueGone is returned by push for a queue that is closed. The Gateway no longer has
// it, so a Dispatch looks for the queue of the destination again.
var errQueueGone = errors.New("dispatch: queue gone")

// queue holds the messages dispatched to one route and delivers them in order from a
// goroutine of its own, so a slow subscriber holds up only its own destination. It lives
// while the route has subscribers, but one that only patterns subscribe to goes once it
// has been empty for idleTimeout.
type queue struct {
	r           route
	counts      *counters     // of the Gateway
	idleTimeout time.Duration // negative is no limit

	mu           sync.Mutex // guards the fields below
	paused       bool
	maxBytes     int // 0 is no limit
	resumeBytes  int
	pending      []Message
	messages     int           // messages not yet given to every subscriber
	pendingBytes int           // size of those messages
	full         bool          // refusing messages until pendingBytes falls to resumeBytes
	room         chan struct{} // closed when a refused message may fit; nil while nobody waits
	// Replaced on every change and never changed in place, so run can go through the
	// slice it read after it lets go of mu.
	subs   []*Subscription
	closed bool

	wake chan struct{} // one slot; wakes run
	done chan struct{} // closed by close
}

func newQueue(r route, p Policy, idleTimeout time.Duration, counts *counters) *queue {
	return &queue{
		r:           r,
		counts:      counts,
		idleTimeout: idleTimeout,
		paused:      p.Paused,
		maxBytes:    p.MaxPendingBytes,
		resumeBytes: p.ResumePendingBytes,
		wake:        make(chan struct{}, 1),
		done:        make(chan struct{}),
	}
}

// patience is how long one Dispatch waits for full queues, all of them together. Its time
// starts with the first wait, so a Dispatch that finds room makes no timer.
type patience struct {
	limit time.Duration // 0 or less does not wait
	timer *time.Timer
	over  bool
}

func (p *patience) stop() {
	if p.timer != nil {
		p.timer.Stop()
	}
}

// pushWait is push that waits for room in a full queue as long as p allows. When there is
// room, every sender that waits tries again, in no order.
func (q *queue) pushWait(m Message, p *patience) error {
	for {
		room, err := q.push(m, p.limit > 0 && !p.over)
		if room == nil {
			return err
		}
		if p.timer == nil {
			p.timer = time.NewTimer(p.limit)
		}
		select {
		case <-room:
		case <-q.done:
		case <-p.timer.C:
			p.over = true
		}
	}
}

// push adds m to the queue, or returns ErrMessageTooLarge, ErrPaused or ErrQueueFull, or
// errQueueGone when the queue is closed. With wait, a full queue also returns a channel
// that is closed when m may fit.
func (q *queue) push(m Message, wait bool) (room <-chan struct{}, err error) {
	size := m.size()
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil, errQueueGone
	}
	if q.maxBytes > 0 && size > q.maxBytes {
		q.mu.Unlock()
		return nil, ErrMessageTooLarge
	}
	if q.paused {
		q.mu.Unlock()
		return nil, ErrPaused
	}
	if q.maxBytes > 0 && (q.full || q.pendingBytes+size > q.maxBytes) {
		// A queue that already holds no more than resumeBytes refuses only m and does not
		// turn full.
		q.full = q.pendingBytes > q.resumeBytes
		if wait {
			if q.room == nil {
				q.room = make(chan struct{})
			}
			room = q.room
		}
		q.mu.Unlock()
		return room, ErrQueueFull
	}
	q.pending = append(q.pending, m)
	q.messages++
	q.pendingBytes += size
	q.mu.Unlock()
	q.counts.queued.Add(1)

	// Leave one wake-up signal; if one is already waiting, that is enough.
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return nil, nil
}

// retryLocked has the senders that wait for room try again. q.mu must be held.
func (q *queue) retryLocked() {
	if q.room != nil {
		close(q.room)
		q.room = nil
	}
}

// drainedLocked lets messages in again if the queue has drained far enough. q.mu must be
// held.
func (q *queue) drainedLocked() {
	if q.full && q.pendingBytes > q.resumeBytes {
		return
	}
	q.full = false
	q.retryLocked()
}

// release gives back the n bytes of a message every subscriber now has.
func (q *queue) release(n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.messages--
	q.pendingBytes -= n
	q.drainedLocked()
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
	q.retryLocked()
}

// purge drops the messages run has not taken up yet and returns how many it dropped and
// their size in bytes.
func (q *queue) purge() (messages, bytes int) {
	q.mu.Lock()
	for _, m := range q.pending {
		bytes += m.size()
	}
	messages = len(q.pending)
	q.pending = nil
	q.messages -= messages
	q.pendingBytes -= bytes
	q.drainedLocked()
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

// closeIdle closes the queue if it holds no message and only patterns subscribe to it, and
// reports whether it did. No push can add a message in between, so none is lost.
func (q *queue) closeIdle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.messages > 0 {
		return false
	}
	for _, sub := range q.subs {
		if sub.r == q.r {
			return false
		}
	}
	q.closed = true
	close(q.done)
	return true
}

// run delivers the queued messages until the queue is closed. It calls idle whenever the
// queue has had nothing to deliver for idleTimeout.
func (q *queue) run(idle func(*queue)) {
	var timer *time.Timer
	var expired <-chan time.Time // stays nil, which is never ready, without a timeout
	if q.idleTimeout > 0 {
		timer = time.NewTimer(q.idleTimeout)
		defer timer.Stop()
		expired = timer.C
	}
	for {
		select {
		case <-q.done:
			return
		case <-expired:
			idle(q)
			timer.Reset(q.idleTimeout)
			continue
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
			q.release(m.size())
		}
		if timer != nil {
			timer.Reset(q.idleTimeout)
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
