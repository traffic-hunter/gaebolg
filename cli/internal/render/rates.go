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

import "github.com/traffic-hunter/gaebolg/cli/internal/client"

// Rates is how fast the dispatch counters grew between two snapshots, per second.
type Rates struct {
	Received  float64
	Queued    float64
	Delivered float64
	Dropped   float64
	Refused   float64 // full, too large, closing and paused together
	Purged    float64
	Skipped   float64
}

// RatesBetween returns the rates from prev to cur by the server's own clock, or nil when
// they cannot be told: no time passed, or the server restarted in between and its
// counters began again.
func RatesBetween(prev, cur client.Snapshot) *Rates {
	secs := cur.Server.Timestamp.Sub(prev.Server.Timestamp).Seconds()
	if secs <= 0 || !cur.Server.StartedAt.Equal(prev.Server.StartedAt) {
		return nil
	}
	p, c := prev.Dispatch, cur.Dispatch
	pairs := [...][2]uint64{
		{p.Received, c.Received},
		{p.Queued, c.Queued},
		{p.Delivered, c.Delivered},
		{p.Dropped, c.Dropped},
		{refused(p), refused(c)},
		{p.Purged, c.Purged},
		{p.Skipped, c.Skipped},
	}
	var per [len(pairs)]float64
	for i, pc := range pairs {
		if pc[1] < pc[0] {
			return nil
		}
		per[i] = float64(pc[1]-pc[0]) / secs
	}
	return &Rates{
		Received:  per[0],
		Queued:    per[1],
		Delivered: per[2],
		Dropped:   per[3],
		Refused:   per[4],
		Purged:    per[5],
		Skipped:   per[6],
	}
}

func refused(d client.Dispatch) uint64 {
	return d.RefusedFull + d.RefusedTooLarge + d.RefusedClosed + d.RefusedPaused
}
