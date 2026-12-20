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
	"fmt"
	"io"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// QueuePolicy writes the policy p of destination in group, as a change left it. Each limit
// is named as the flag of "gaebolg-cli queue limit" that changes it.
func QueuePolicy(w io.Writer, group, destination string, p client.QueuePolicy, o Options) {
	state := paint("open", green, o)
	if p.Paused {
		state = paint("paused", yellow, o)
	}
	setting(w, "queue", groupName(group)+" "+destination, o)
	setting(w, "state", state, o)
	setting(w, "max pending bytes", bytesSetting(p.MaxPendingBytes), o)
	setting(w, "resume pending bytes", bytesSetting(p.ResumePendingBytes), o)
}

// Purged writes what a purge of destination in group dropped.
func Purged(w io.Writer, group, destination string, p client.Purged, o Options) {
	name := groupName(group) + " " + destination
	if p.Messages == 0 {
		fmt.Fprintf(w, "Purged nothing from %s: no message was waiting.\n", name)
		return
	}
	messages := "messages"
	if p.Messages == 1 {
		messages = "message"
	}
	fmt.Fprintf(w, "Purged %d %s, %s, from %s.\n", p.Messages, messages, byteSize(uint64(p.Bytes)), name)
}

// groupName returns the name group is known by: an empty one is the default group.
func groupName(group string) string {
	if group == "" {
		return "default"
	}
	return group
}
