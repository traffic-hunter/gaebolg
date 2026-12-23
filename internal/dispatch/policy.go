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

// Policy is how the queue of one destination in one group takes messages. A destination
// follows the Options of the Gateway until SetPolicy gives it a policy of its own, and
// keeps that policy, through every queue it gets, until ResetPolicy.
type Policy struct {
	Paused             bool // refusing every message with ErrPaused
	MaxPendingBytes    int  // 0 is no limit
	ResumePendingBytes int  // a full queue takes messages again at or below this
}

// policy returns the policy a destination without one of its own gets from o.
func (o Options) policy() Policy {
	return Policy{MaxPendingBytes: o.MaxPendingBytes, ResumePendingBytes: o.ResumePendingBytes}
}

// withDefaults reads the limits of p as NewGateway reads those of Options.
func (p Policy) withDefaults() Policy {
	o := withDefaults(Options{MaxPendingBytes: p.MaxPendingBytes, ResumePendingBytes: p.ResumePendingBytes})
	p.MaxPendingBytes, p.ResumePendingBytes = o.MaxPendingBytes, o.ResumePendingBytes
	return p
}

// SetPolicy calls change with the policy in effect for destination in group, and gives
// the destination the policy change leaves as its own. Its queue, if it has one, takes it
// at once: a lower limit can leave the queue full. It returns the policy before and after
// the change; when change returns an error, nothing changes and SetPolicy returns that
// error. change runs while the Gateway is locked, so it must not call the Gateway.
//
// The policy in effect is the destination's own, or else that of its queue, or else the
// one Options gives a new queue. Its limits are read as NewGateway reads those of Options.
func (g *Gateway) SetPolicy(group, destination string, change func(*Policy) error) (old, now Policy, err error) {
	r, err := exactRoute(group, destination)
	if err != nil {
		return Policy{}, Policy{}, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	old, _ = g.policyLocked(r)
	now = old
	if err := change(&now); err != nil {
		return Policy{}, Policy{}, err
	}
	now = now.withDefaults()
	g.policies[r] = now
	if q := g.queues[r]; q != nil {
		q.setPolicy(now)
	}
	return old, now, nil
}

// ResetPolicy takes away the policy of destination in group, which then follows the
// Options of the Gateway again: its queue, if it has one, is resumed and takes the limits
// of the options at once. It returns the policy before and after; a destination with no
// policy of its own keeps the one it has.
func (g *Gateway) ResetPolicy(group, destination string) (old, now Policy, err error) {
	r, err := exactRoute(group, destination)
	if err != nil {
		return Policy{}, Policy{}, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	old, own := g.policyLocked(r)
	if !own {
		return old, old, nil
	}
	delete(g.policies, r)
	now = g.opts.policy()
	if q := g.queues[r]; q != nil {
		q.setPolicy(now)
	}
	return old, now, nil
}

// Purge drops the messages the queue of destination in group holds and has not yet
// taken up for delivery, and returns how many it dropped and their size in bytes. Those it
// has taken up are still delivered. It returns ErrNoQueue for a destination without
// subscribers.
func (g *Gateway) Purge(group, destination string) (messages, bytes int, err error) {
	r, err := exactRoute(group, destination)
	if err != nil {
		return 0, 0, err
	}

	g.mu.Lock()
	q := g.queues[r]
	g.mu.Unlock()
	if q == nil {
		return 0, 0, ErrNoQueue
	}
	messages, bytes = q.purge()
	return messages, bytes, nil
}

// policyLocked returns the policy in effect for r and whether it is r's own. g.mu must be
// held.
func (g *Gateway) policyLocked(r route) (Policy, bool) {
	if p, ok := g.policies[r]; ok {
		return p, true
	}
	if q := g.queues[r]; q != nil {
		return q.policy(), false
	}
	return g.opts.policy(), false
}
