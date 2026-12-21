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
// The destination of a pattern subscription or a pattern Dispatch is a pattern.
type route struct {
	group       string
	destination string
}

// segments returns where r sits in the trees of a Gateway: its group, then the segments
// of its destination.
func (r route) segments() []string {
	return append([]string{r.group}, segments(r.destination)...)
}

// Gateway takes the messages clients send and hands each one to the queue of its
// destination in its group. Its methods may be called from many goroutines at once.
type Gateway struct {
	counts   counters
	mu       sync.Mutex
	opts     Options             // what new queues get, with the defaults filled in
	queues   map[route]*queue    // only routes that have subscribers
	paths    tree[*queue]        // the same queues, by their segments
	patterns tree[*Subscription] // the pattern subscriptions, by their segments
	policies map[route]Policy    // routes with a policy of their own, with or without a queue
	closed   bool
	wg       sync.WaitGroup // one count per queue goroutine, including those of queues Cancel closed
}

// Subscription is one subscriber's subscription to one destination, or to every
// destination a pattern matches.
type Subscription struct {
	g         *Gateway
	r         route
	s         Subscriber
	queues    []*queue // those it is a subscriber of; guarded by g.mu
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
// empty group is DefaultGroup. A pattern destination subscribes s to every destination
// it matches: s joins the queue of each, and of each that gets a queue later.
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
	sub := &Subscription{g: g, r: r, s: s}
	if IsPattern(r.destination) {
		path := r.segments()
		g.patterns.put(path, sub)
		for _, q := range g.paths.search(path) {
			sub.join(q)
		}
		return sub, nil
	}
	q := g.queues[r]
	if q == nil {
		q = g.startLocked(r, g.patternsLocked(r))
	}
	sub.join(q)
	return sub, nil
}

// join makes sub a subscriber of q. g.mu must be held.
func (sub *Subscription) join(q *queue) {
	q.add(sub)
	sub.queues = append(sub.queues, q)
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
		return // Close has closed the queues already
	}
	if IsPattern(sub.r.destination) {
		g.patterns.delete(sub.r.segments(), sub)
	}
	for _, q := range sub.queues {
		if q.remove(sub) == 0 {
			g.stopLocked(q)
		}
	}
	sub.queues = nil
}

// startLocked makes the queue of r, which has none, with subs as its first subscribers.
// g.mu must be held.
func (g *Gateway) startLocked(r route, subs []*Subscription) *queue {
	p, _ := g.policyLocked(r)
	q := newQueue(r, p, &g.counts)
	g.queues[r] = q
	g.paths.put(r.segments(), q)
	for _, sub := range subs {
		sub.join(q)
	}
	g.wg.Go(q.run)
	return q
}

// stopLocked takes away q, which has no subscriber left. g.mu must be held.
func (g *Gateway) stopLocked(q *queue) {
	delete(g.queues, q.r)
	g.paths.delete(q.r.segments(), q)
	q.close()
}

// patternsLocked returns the pattern subscriptions that match r, a destination. g.mu must
// be held.
func (g *Gateway) patternsLocked(r route) []*Subscription {
	if g.patterns.root.children[r.group] == nil {
		return nil // the group has no pattern subscription, so nothing to walk
	}
	return g.patterns.match(r.segments())
}

// Fanout is how many queues a message went to.
type Fanout struct {
	Queued  int // queues that took the message
	Refused int // queues that refused it
}

// Dispatch queues m for every subscriber of its destination in its group, those of the
// patterns that match it included, and returns without waiting for them. A message nobody
// subscribed to is dropped, and a subscriber that skips m does not stop the others. It
// returns ErrQueueFull or ErrMessageTooLarge when m is over the limits of the policy in
// effect for its destination; ErrPaused when that policy pauses it; ErrClosed after Close;
// and an error for an invalid group or destination.
//
// A pattern destination sends m to the queue of every destination it matches, with the
// Destination of each. It returns an error only when every one of those queues refuses
// m, and then the first.
func (g *Gateway) Dispatch(m Message) error {
	_, err := g.DispatchFanout(m)
	return err
}

// DispatchFanout is Dispatch that also tells how many queues took m and how many refused
// it.
func (g *Gateway) DispatchFanout(m Message) (Fanout, error) {
	r, err := newRoute(m.Group, m.Destination)
	if err != nil {
		return Fanout{}, err
	}
	m.Group = r.group
	g.counts.received.Add(1)
	if IsPattern(r.destination) {
		g.counts.patterns.Add(1)
		return g.dispatchPattern(r, m)
	}

	g.mu.Lock()
	closed, q := g.closed, g.queues[r]
	if q == nil && !closed {
		// Patterns that match a destination with no subscriber of its own get it a queue.
		if subs := g.patternsLocked(r); len(subs) > 0 {
			q = g.startLocked(r, subs)
		}
	}
	p, own := g.policies[r]
	if !own {
		p = g.opts.policy()
	}
	g.mu.Unlock()

	var f Fanout
	if q != nil {
		err = q.push(m)
		f = fanoutOf(err)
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

	g.countRefused(err)
	return f, err
}

// dispatchPattern is DispatchFanout of m to the destinations the pattern r matches.
func (g *Gateway) dispatchPattern(r route, m Message) (Fanout, error) {
	g.mu.Lock()
	closed := g.closed
	var queues []*queue
	if !closed {
		queues = g.paths.search(r.segments())
	}
	g.mu.Unlock()

	if closed {
		g.countRefused(ErrClosed)
		return Fanout{}, ErrClosed
	}
	if len(queues) == 0 {
		g.counts.dropped.Add(1)
		return Fanout{}, nil
	}
	var f Fanout
	var first error
	for _, q := range queues {
		m.Destination = q.r.destination
		err := q.push(m)
		g.countRefused(err)
		one := fanoutOf(err)
		f.Queued += one.Queued
		f.Refused += one.Refused
		if err != nil && first == nil {
			first = err
		}
	}
	if f.Queued > 0 {
		return f, nil
	}
	return f, first
}

// fanoutOf is the Fanout of a push to one queue that returned err.
func fanoutOf(err error) Fanout {
	if err != nil {
		return Fanout{Refused: 1}
	}
	return Fanout{Queued: 1}
}

// countRefused counts a message a queue refused with err, if it did.
func (g *Gateway) countRefused(err error) {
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
	g.paths, g.patterns = tree[*queue]{}, tree[*Subscription]{}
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

// exactRoute is newRoute for one destination, which a pattern is not.
func exactRoute(group, destination string) (route, error) {
	r, err := newRoute(group, destination)
	if err == nil && IsPattern(destination) {
		return route{}, fmt.Errorf("%w: %q is a pattern, not one destination", ErrInvalidDestination, destination)
	}
	return r, err
}
