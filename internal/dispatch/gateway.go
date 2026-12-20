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
	"sync/atomic"
)

var (
	// ErrQueueFull is returned when the queue of a destination holds too many bytes to take
	// the message.
	ErrQueueFull = errors.New("dispatch: queue full")
	// ErrMessageTooLarge is returned for a message larger than a queue may ever hold.
	ErrMessageTooLarge = errors.New("dispatch: message too large")
	// ErrPaused is returned for a message to a destination whose Policy pauses it.
	ErrPaused = errors.New("dispatch: queue paused")
	// ErrClosed is returned by a Gateway that is closed.
	ErrClosed = errors.New("dispatch: gateway closed")
	// ErrNoQueue is returned by Purge for a destination that has no subscribers.
	ErrNoQueue = errors.New("dispatch: no queue")
)

// Options configures a Gateway. The zero value uses the defaults.
//
// A queue counts the Body bytes of each message from Dispatch until every subscriber has
// it. Once it is full, it refuses every message until it falls to ResumePendingBytes.
type Options struct {
	MaxPendingBytes    int // most bytes a queue holds (default: no limit)
	ResumePendingBytes int // a full queue takes messages again at or below this (default 3/4 of MaxPendingBytes)
}

// Message is one message a client sent to a destination.
type Message struct {
	ID          string // names the message to every subscriber; dispatch does not read it
	Group       string // destination group; empty means DefaultGroup
	Destination string // where the message goes, such as /orders
	ContentType string // type of Body; empty when the sender gave none
	Body        []byte // nobody changes it once the message is dispatched
}

// Subscriber takes the messages of the subscriptions it holds.
type Subscriber interface {
	// Deliver hands m to the subscriber. It must not block: a subscriber that cannot take
	// m now skips it and returns false. Every subscriber is given the same Body, which it
	// must not change.
	Deliver(m Message) bool
}

// route names the subscribers a message goes to: those of one destination in one group.
type route struct {
	group       string
	destination string
}

// Gateway takes the messages clients send and hands each one to the queue of its
// destination in its group. Its methods may be called from many goroutines at once.
type Gateway struct {
	counts   counters
	mu       sync.Mutex
	opts     Options          // what new queues get, with the defaults filled in
	queues   map[route]*queue // only routes that have subscribers
	policies map[route]Policy // routes with a policy of their own, with or without a queue
	closed   bool
	wg       sync.WaitGroup // one count per queue goroutine, including those of queues Cancel closed
}

// Subscription is one subscriber's subscription to one destination.
type Subscription struct {
	g         *Gateway
	q         *queue
	r         route
	s         Subscriber
	cancelled atomic.Bool
}

// NewGateway returns a Gateway with no subscriptions. A MaxPendingBytes of 0 or less is no
// limit, and a ResumePendingBytes not above 0 and below MaxPendingBytes is the default.
func NewGateway(opts Options) *Gateway {
	return &Gateway{
		opts:     withDefaults(opts),
		queues:   make(map[route]*queue),
		policies: make(map[route]Policy),
	}
}

// Options returns the options that queues made from now on get, with the defaults filled
// in. SetOptions takes them back unchanged.
func (g *Gateway) Options() Options {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.opts
}

// SetOptions changes the options of the queues made from now on, and reads opts as
// NewGateway does. A queue keeps the options it was made with: a destination gets a queue
// with its first subscriber and loses it with its last. A destination with a Policy of its
// own does not use the options.
func (g *Gateway) SetOptions(opts Options) {
	opts = withDefaults(opts)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.opts = opts
}

func withDefaults(opts Options) Options {
	if opts.MaxPendingBytes <= 0 {
		opts.MaxPendingBytes, opts.ResumePendingBytes = 0, 0
	} else if opts.ResumePendingBytes <= 0 || opts.ResumePendingBytes >= opts.MaxPendingBytes {
		// At least one byte below the limit, even for a tiny one.
		opts.ResumePendingBytes = opts.MaxPendingBytes - max(1, opts.MaxPendingBytes/4)
	}
	return opts
}

// Subscribe has s given the messages dispatched to destination in group from now on. An
// empty group is DefaultGroup.
func (g *Gateway) Subscribe(group, destination string, s Subscriber) (*Subscription, error) {
	r, err := newRoute(group, destination)
	if err != nil {
		return nil, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, ErrClosed
	}
	q := g.queues[r]
	if q == nil {
		p, _ := g.policyLocked(r)
		q = newQueue(p, &g.counts)
		g.queues[r] = q
		g.wg.Go(q.run)
	}
	sub := &Subscription{g: g, q: q, r: r, s: s}
	q.add(sub)
	return sub, nil
}

// Cancel ends the subscription. A Deliver that is running may finish, but none starts
// after Cancel returns. The last subscription of a destination takes its queue with it,
// along with the messages still in it. Calling Cancel again does nothing.
func (sub *Subscription) Cancel() {
	if !sub.cancelled.CompareAndSwap(false, true) {
		return
	}

	g := sub.g
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return // Close has closed the queue already
	}
	if sub.q.remove(sub) == 0 {
		delete(g.queues, sub.r)
		sub.q.close()
	}
}

// Dispatch queues m for every subscriber of its destination in its group and returns
// without waiting for them. A message nobody subscribed to is dropped, and a subscriber
// that skips m does not stop the others. It returns ErrQueueFull or ErrMessageTooLarge
// when m is over the limits of the policy in effect for its destination; ErrPaused when
// that policy pauses it; ErrClosed after Close; and an error for an invalid group or
// destination.
func (g *Gateway) Dispatch(m Message) error {
	r, err := newRoute(m.Group, m.Destination)
	if err != nil {
		return err
	}
	m.Group = r.group
	g.counts.received.Add(1)

	g.mu.Lock()
	closed, q := g.closed, g.queues[r]
	p, own := g.policies[r]
	if !own {
		p = g.opts.policy()
	}
	g.mu.Unlock()

	if q != nil {
		err = q.push(m)
	} else {
		// Too large is about the message alone, so it is refused even with no subscriber.
		switch {
		case p.MaxPendingBytes > 0 && len(m.Body) > p.MaxPendingBytes:
			err = ErrMessageTooLarge
		case closed:
			err = ErrClosed
		case p.Paused:
			err = ErrPaused
		default:
			g.counts.dropped.Add(1)
		}
	}

	switch err {
	case ErrMessageTooLarge:
		g.counts.refusedTooLarge.Add(1)
	case ErrClosed:
		g.counts.refusedClosed.Add(1)
	case ErrPaused:
		g.counts.refusedPaused.Add(1)
	case ErrQueueFull:
		g.counts.refusedFull.Add(1)
	}
	return err
}

// Close stops every queue and drops the messages still in them. It waits for each Deliver
// that is running to return, so none runs once Close returns. After Close, Subscribe and
// Dispatch return ErrClosed, and Cancel does nothing. Calling Close again does nothing.
func (g *Gateway) Close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	queues := g.queues
	g.queues = make(map[route]*queue)
	g.mu.Unlock()

	for _, q := range queues {
		q.close()
	}
	// Outside g.mu, since a Deliver may itself call into the Gateway. No Subscribe adds to
	// wg now that closed is set.
	g.wg.Wait()
}

// newRoute checks a group and a destination and returns their route.
func newRoute(group, destination string) (route, error) {
	group, err := normalizeGroup(group)
	if err != nil {
		return route{}, err
	}
	if err := checkDestination(destination); err != nil {
		return route{}, err
	}
	return route{group, destination}, nil
}
