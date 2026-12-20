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

package render

import (
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

func TestRatesBetween(t *testing.T) {
	prev := snapshot()
	cur := snapshot()
	cur.Server.Timestamp = prev.Server.Timestamp.Add(2 * time.Second)
	cur.Dispatch.Received += 200
	cur.Dispatch.Queued += 100
	cur.Dispatch.Delivered += 300
	cur.Dispatch.Dropped += 2
	cur.Dispatch.RefusedFull += 3
	cur.Dispatch.RefusedTooLarge += 2
	cur.Dispatch.RefusedClosed += 1
	cur.Dispatch.RefusedPaused += 2
	cur.Dispatch.Purged += 6
	cur.Dispatch.Skipped += 4

	got := RatesBetween(prev, cur)
	want := Rates{Received: 100, Queued: 50, Delivered: 150, Dropped: 1, Refused: 4, Purged: 3, Skipped: 2}
	if got == nil || *got != want {
		t.Errorf("RatesBetween = %+v, want %+v", got, want)
	}
}

func TestRatesBetweenUnknown(t *testing.T) {
	later := func(s client.Snapshot) client.Snapshot {
		s.Server.Timestamp = s.Server.Timestamp.Add(time.Second)
		return s
	}
	tests := []struct {
		name string
		cur  func(client.Snapshot) client.Snapshot
	}{
		{"no time between them", func(s client.Snapshot) client.Snapshot { return s }},
		{"the clock went back", func(s client.Snapshot) client.Snapshot {
			s.Server.Timestamp = s.Server.Timestamp.Add(-time.Second)
			return s
		}},
		{"the server restarted", func(s client.Snapshot) client.Snapshot {
			s = later(s)
			s.Server.StartedAt = s.Server.StartedAt.Add(time.Minute)
			return s
		}},
		{"a counter went back", func(s client.Snapshot) client.Snapshot {
			s = later(s)
			s.Dispatch.Skipped--
			return s
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			prev := snapshot()
			if got := RatesBetween(prev, tc.cur(prev)); got != nil {
				t.Errorf("RatesBetween = %+v, want nil", got)
			}
		})
	}
}
