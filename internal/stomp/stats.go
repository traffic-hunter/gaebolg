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

package stomp

import (
	"maps"
	"sync"
	"sync/atomic"
)

// Stats describes the sessions of a Handler at one moment.
type Stats struct {
	Sessions      int64          // sessions whose CONNECT was accepted and that have not ended
	Subscriptions int64          // subscriptions those sessions hold
	ErrorsSent    map[int]uint64 // ERROR frames sent since the Handler was made, by error code
}

// counters are the Stats of a Handler as its sessions count them.
type counters struct {
	sessions      atomic.Int64
	subscriptions atomic.Int64

	mu     sync.Mutex // guards errors
	errors map[int]uint64
}

func (c *counters) errorSent(code errorCode) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.errors == nil {
		c.errors = make(map[int]uint64)
	}
	c.errors[code.number]++
}

// Stats returns the counts of the Handler.
func (h *Handler) Stats() Stats {
	h.counts.mu.Lock()
	errors := maps.Clone(h.counts.errors)
	h.counts.mu.Unlock()
	if errors == nil {
		errors = make(map[int]uint64)
	}

	return Stats{
		Sessions:      h.counts.sessions.Load(),
		Subscriptions: h.counts.subscriptions.Load(),
		ErrorsSent:    errors,
	}
}
