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
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// maxHeartbeat is the longest interval a heart-beat header can ask for. Twice this value
// still fits in a time.Duration, which the read deadline needs.
const maxHeartbeat = math.MaxInt64 / 2 / time.Millisecond * time.Millisecond

// heartbeatBytes is a heartbeat on the wire. Every session queues the same slice, and
// nothing writes to it.
var heartbeatBytes = Frame{Command: Heartbeat}.AppendTo(nil)

// parseHeartbeat reads the value of a heart-beat header such as "1000,500". The first
// number is the shortest interval in milliseconds at which the sender can send heartbeats,
// and the second is the interval at which it wants to receive them. Zero means it cannot
// send them, or does not want them.
func parseHeartbeat(value string) (send, receive time.Duration, err error) {
	x, y, found := strings.Cut(value, ",")
	if !found {
		return 0, 0, fmt.Errorf("heart-beat %q is not two numbers", value)
	}
	if send, err = parseMillis(x); err != nil {
		return 0, 0, err
	}
	if receive, err = parseMillis(y); err != nil {
		return 0, 0, err
	}
	return send, receive, nil
}

func parseMillis(s string) (time.Duration, error) {
	ms, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || ms < 0 {
		return 0, fmt.Errorf("heart-beat interval %q is not a number of milliseconds", s)
	}
	if ms > maxHeartbeat.Milliseconds() {
		return maxHeartbeat, nil
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// formatHeartbeat returns the value of a heart-beat header.
func formatHeartbeat(send, receive time.Duration) string {
	return strconv.FormatInt(send.Milliseconds(), 10) + "," + strconv.FormatInt(receive.Milliseconds(), 10)
}

// heartbeatInterval returns how often heartbeats flow in one direction, given what the
// sending side can do and what the receiving side wants. It is the larger of the two, and
// zero, which turns heartbeats off, when either side says zero.
func heartbeatInterval(sender, receiver time.Duration) time.Duration {
	if sender == 0 || receiver == 0 {
		return 0
	}
	return max(sender, receiver)
}

// pinger sends a heartbeat to one connection at a fixed interval. It runs on a timer and
// has no goroutine of its own between two heartbeats.
type pinger struct {
	mu      sync.Mutex // guards the two fields below
	timer   *time.Timer
	stopped bool
}

// startPinger sends a heartbeat to c every interval until stop is called.
func startPinger(c *transport.Conn, every time.Duration) *pinger {
	p := &pinger{}

	// The timer can fire before AfterFunc returns, so the field is set under the lock that
	// the function takes.
	p.mu.Lock()
	defer p.mu.Unlock()

	p.timer = time.AfterFunc(every, func() {
		// A client that is not reading its socket misses this heartbeat and gets the next one.
		c.TrySend(heartbeatBytes)

		p.mu.Lock()
		defer p.mu.Unlock()
		if !p.stopped {
			p.timer.Reset(every)
		}
	})
	return p
}

// stop ends the heartbeats. It does nothing on a nil pinger, which is what a session
// without heartbeats has.
func (p *pinger) stop() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stopped = true
	p.timer.Stop()
}
