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
	"strconv"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// Settings writes the settings s of the server whose monitor is at addr. Each setting is
// named as the flag of "gaebolg-cli settings set" that changes it.
func Settings(w io.Writer, s client.Settings, addr string, o Options) {
	header(w, "Gaebolg Settings", addr, o)

	section(w, "Log", o)
	setting(w, "log level", s.Log.Level, o)

	section(w, "New connections", o)
	setting(w, "max frame size", bytesSetting(s.Stomp.MaxFrameSize), o)
	setting(w, "connect timeout", s.Stomp.ConnectTimeout, o)
	setting(w, "heartbeat send", s.Stomp.HeartbeatSend, o)
	setting(w, "heartbeat receive", s.Stomp.HeartbeatReceive, o)
	setting(w, "max subscriptions", strconv.Itoa(s.Stomp.MaxSubscriptions), o)

	section(w, "New queues", o)
	setting(w, "max pending bytes", bytesSetting(s.Dispatch.MaxPendingBytes), o)
	setting(w, "resume pending bytes", bytesSetting(s.Dispatch.ResumePendingBytes), o)

	fmt.Fprintln(w)
	fmt.Fprintln(w, paint("The log level changes at once; the limits apply to the connections and queues", muted, o))
	fmt.Fprintln(w, paint("made after a change. 'gaebolg-cli settings set --help' lists what can change.", muted, o))
}

func setting(w io.Writer, name, value string, o Options) {
	if value == "off" || value == "none" {
		value = paint(value, muted, o)
	}
	fmt.Fprintf(w, "  %s %s\n", paint(fmt.Sprintf("%-20s", name), cyan, o), value)
}

// bytesSetting writes a size in bytes as it is set, and in larger units; 0 is no limit.
func bytesSetting(n int) string {
	if n <= 0 {
		return "none"
	}
	if n < 1024 {
		return strconv.Itoa(n)
	}
	return fmt.Sprintf("%d (%s)", n, byteSize(uint64(n)))
}
