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
	"cmp"
	"slices"
	"sync/atomic"
)

// Stats counts what a Gateway did with messages since it was made.
type Stats struct {
	Received        uint64 // Dispatch calls for a valid destination
	Patterns        uint64 // of those, the calls for a pattern
	Queued          uint64 // messages a queue took
	Dropped         uint64 // messages nobody subscribed to
	RefusedFull     uint64 // messages refused with ErrQueueFull
	RefusedTooLarge uint64 // messages refused with ErrMessageTooLarge
	RefusedClosed   uint64 // messages refused with ErrClosed
	RefusedPaused   uint64 // messages refused with ErrPaused
	Purged          uint64 // messages Purge dropped
	Delivered       uint64 // Deliver calls that took the message
	Skipped         uint64 // Deliver calls that skipped it, as a slow subscriber does
}

// counters are the Stats of a Gateway as it counts them.
type counters struct {
	received, patterns, queued, dropped         atomic.Uint64
	refusedFull, refusedTooLarge, refusedClosed atomic.Uint64
	refusedPaused, purged                       atomic.Uint64
	delivered, skipped                          atomic.Uint64
}

// QueueStats is what the queue of one destination holds at one moment. A destination with
// a Policy of its own and no subscribers has no queue, and holds nothing.
type QueueStats struct {
	Group              string
	Destination        string
	Subscribers        int
	Messages           int  // messages not yet given to every subscriber
	PendingBytes       int  // Body and Headers bytes of those messages
	MaxPendingBytes    int  // 0 is no limit
	ResumePendingBytes int  // a full queue takes messages again at or below this
	Full               bool // refusing messages until PendingBytes falls to ResumePendingBytes
	Paused             bool // refusing every message with ErrPaused
	Custom             bool // runs by a Policy of its own rather than the Options of the Gateway
}

// Stats returns the counts of the Gateway. Each count is read on its own, so a message on
// its way may show in one count and not yet in the next.
func (g *Gateway) Stats() Stats {
	c := &g.counts
	return Stats{
		Received:        c.received.Load(),
		Patterns:        c.patterns.Load(),
		Queued:          c.queued.Load(),
		Dropped:         c.dropped.Load(),
		RefusedFull:     c.refusedFull.Load(),
		RefusedTooLarge: c.refusedTooLarge.Load(),
		RefusedClosed:   c.refusedClosed.Load(),
		RefusedPaused:   c.refusedPaused.Load(),
		Purged:          c.purged.Load(),
		Delivered:       c.delivered.Load(),
		Skipped:         c.skipped.Load(),
	}
}

// Queues returns the queues of group, or of every group when group is empty, sorted by
// group and destination. A destination has a queue while it has subscribers of its own, or
// while it is in use when only patterns match it. It is listed while it has a queue or a
// Policy of its own.
func (g *Gateway) Queues(group string) ([]QueueStats, error) {
	if group != "" {
		var err error
		if group, err = normalizeGroup(group); err != nil {
			return nil, err
		}
	}

	g.mu.Lock()
	routes := make(map[route]*queue, len(g.queues))
	for r, q := range g.queues {
		if group == "" || r.group == group {
			routes[r] = q
		}
	}
	own := make(map[route]Policy)
	for r, p := range g.policies {
		if group == "" || r.group == group {
			own[r] = p
		}
	}
	g.mu.Unlock()

	// Each queue is read outside g.mu, so Dispatch and Subscribe do not wait on the list.
	list := make([]QueueStats, 0, len(routes))
	for r, q := range routes {
		s := q.stats()
		_, s.Custom = own[r]
		list = append(list, s)
	}
	for r, p := range own {
		if routes[r] == nil {
			list = append(list, QueueStats{
				Group:              r.group,
				Destination:        r.destination,
				MaxPendingBytes:    p.MaxPendingBytes,
				ResumePendingBytes: p.ResumePendingBytes,
				Paused:             p.Paused,
				Custom:             true,
			})
		}
	}
	slices.SortFunc(list, func(a, b QueueStats) int {
		return cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Destination, b.Destination))
	})
	return list, nil
}
