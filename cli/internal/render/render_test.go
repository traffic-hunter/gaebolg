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
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// update rewrites the golden files with what the code prints now: go test -update.
var update = flag.Bool("update", false, "rewrite the golden files")

// golden compares got with testdata/name.golden.
func golden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name+".golden")
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("%s differs from %s; got:\n%s", name, path, got)
	}
}

func snapshot() client.Snapshot {
	started := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	return client.Snapshot{
		Server: client.Server{
			Version: "v0.3.0", StartedAt: started, Timestamp: started.Add(time.Hour + 2*time.Minute + 3*time.Second),
			UptimeMillis: (time.Hour + 2*time.Minute + 3*time.Second).Milliseconds(),
		},
		Runtime: client.Runtime{
			Goroutines: 42, GOMAXPROCS: 8, NumCPU: 10, HeapAlloc: 6 << 20, HeapSys: 8 << 20,
			HeapObjects: 12345, GCCycles: 7, GCPauseTotalNanos: 350_000,
		},
		Connections: client.Connections{Current: 3, Accepted: 10, Closed: 7, Sessions: 2, Subscriptions: 4},
		SendQueues:  client.SendQueues{PendingBytes: 2048, NotWritable: 1},
		Dispatch: client.Dispatch{
			Received: 1206, Patterns: 12, Queued: 1100, Dropped: 40, RefusedFull: 30, RefusedTooLarge: 20, RefusedClosed: 10,
			RefusedPaused: 6, Purged: 12, Delivered: 2100, Skipped: 5,
		},
		Stomp: client.Stomp{ErrorsSent: map[string]uint64{"3200": 2, "2000": 1}},
		Queues: []client.Queue{
			{Group: "team-a", Destination: "/prices", Subscribers: 1, Messages: 9, PendingBytes: 1100,
				MaxPendingBytes: 1000, ResumePendingBytes: 750, Full: true},
			{Group: "default", Destination: "/orders/with/a/rather/long/destination/name", Subscribers: 2,
				Messages: 3, PendingBytes: 900},
			{Group: "default", Destination: "/audit", Subscribers: 0, Messages: 1500, PendingBytes: 700 << 10,
				MaxPendingBytes: 1 << 20, ResumePendingBytes: 3 << 18, Custom: true},
			{Group: "team-a", Destination: "/quotes", Paused: true, Custom: true},
		},
	}
}

func rates() *Rates {
	return &Rates{Received: 120, Queued: 110, Delivered: 210.5, Dropped: 0, Refused: 1.25, Purged: 0.5, Skipped: 0}
}

func TestDashboard(t *testing.T) {
	tests := []struct {
		name  string
		view  View
		rates *Rates
		group string
	}{
		{"overview", ViewOverview, rates(), ""},
		{"overview-first", ViewOverview, nil, ""},
		{"queues", ViewQueues, nil, ""},
		{"queues-group", ViewQueues, nil, "default"},
		{"runtime", ViewRuntime, nil, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			Dashboard(&b, snapshot(), tc.rates, tc.view, "127.0.0.1:7777", Options{Group: tc.group})
			golden(t, tc.name, b.String())
			checkWidth(t, b.String())
		})
	}
}

// checkWidth checks that no line of out is wider than the dashboard.
func checkWidth(t *testing.T, out string) {
	t.Helper()
	for line := range strings.Lines(out) {
		if n := len([]rune(strings.TrimRight(line, "\n"))); n > width {
			t.Errorf("a line is %d characters, wider than %d: %q", n, width, line)
		}
	}
}

func TestQueuePolicy(t *testing.T) {
	tests := []struct {
		name               string
		group, destination string
		p                  client.QueuePolicy
	}{
		{"queue-policy", "b-team", "/orders/eu", client.QueuePolicy{Paused: true, MaxPendingBytes: 65536,
			ResumePendingBytes: 49152}},
		{"queue-policy-defaults", "", "/orders", client.QueuePolicy{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			QueuePolicy(&b, tc.group, tc.destination, tc.p, Options{})
			golden(t, tc.name, b.String())
			checkWidth(t, b.String())

			var colored bytes.Buffer
			QueuePolicy(&colored, tc.group, tc.destination, tc.p, Options{Color: true})
			if !strings.Contains(colored.String(), "\033[") {
				t.Error("no escape codes with color")
			}
		})
	}
}

func TestPurged(t *testing.T) {
	for _, tc := range []struct {
		group string
		p     client.Purged
		want  string
	}{
		{"b-team", client.Purged{Messages: 12, Bytes: 4096}, "Purged 12 messages, 4.0KiB, from b-team /orders.\n"},
		{"", client.Purged{Messages: 1, Bytes: 3}, "Purged 1 message, 3B, from default /orders.\n"},
		{"", client.Purged{}, "Purged nothing from default /orders: no message was waiting.\n"},
	} {
		var b bytes.Buffer
		Purged(&b, tc.group, "/orders", tc.p, Options{})
		if got := b.String(); got != tc.want {
			t.Errorf("Purged(%+v) = %q, want %q", tc.p, got, tc.want)
		}
	}
}

func TestQueuesEmpty(t *testing.T) {
	var b bytes.Buffer
	Queues(&b, nil, Options{})
	if got := b.String(); got != "  No queues.\n" {
		t.Errorf("got %q", got)
	}

	b.Reset()
	Queues(&b, snapshot().Queues, Options{Group: "nobody"})
	if got := b.String(); got != "  No queues in group nobody.\n" {
		t.Errorf("got %q", got)
	}
}

func TestError(t *testing.T) {
	var b bytes.Buffer
	Error(&b, "127.0.0.1:7777", errors.New("connection refused"), Options{})
	golden(t, "error", b.String())
}

func TestColor(t *testing.T) {
	var plain, colored bytes.Buffer
	Dashboard(&plain, snapshot(), rates(), ViewOverview, "x", Options{})
	Dashboard(&colored, snapshot(), rates(), ViewOverview, "x", Options{Color: true})
	if strings.Contains(plain.String(), "\033[") {
		t.Error("escape codes without color")
	}
	if !strings.Contains(colored.String(), "\033[") {
		t.Error("no escape codes with color")
	}
}

func TestValidView(t *testing.T) {
	for _, v := range []View{ViewOverview, ViewQueues, ViewRuntime} {
		if !ValidView(v) {
			t.Errorf("ValidView(%q) = false", v)
		}
	}
	if ValidView("jvm") {
		t.Error(`ValidView("jvm") = true`)
	}
}

func TestBanner(t *testing.T) {
	var b bytes.Buffer
	Banner(&b, "v0.3.0", Options{})
	golden(t, "banner", b.String())

	b.Reset()
	Banner(&b, "v0.3.0", Options{Color: true})
	if !strings.Contains(b.String(), "\033[") {
		t.Error("no escape codes with color")
	}
}

func TestSettings(t *testing.T) {
	tests := []struct {
		name string
		s    client.Settings
	}{
		{"settings", client.Settings{
			Log: client.LogSettings{Level: "DEBUG"},
			Stomp: client.StompSettings{MaxFrameSize: 65536, ConnectTimeout: "5s", HeartbeatSend: "2s",
				HeartbeatReceive: "off", MaxSubscriptions: 50},
			Dispatch: client.DispatchSettings{MaxPendingBytes: 1 << 20, ResumePendingBytes: 3 << 18},
		}},
		{"settings-defaults", client.Settings{
			Log: client.LogSettings{Level: "INFO"},
			Stomp: client.StompSettings{MaxFrameSize: 1 << 20, ConnectTimeout: "10s", HeartbeatSend: "1s",
				HeartbeatReceive: "1s", MaxSubscriptions: 1000},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			Settings(&b, tc.s, "127.0.0.1:7777", Options{})
			golden(t, tc.name, b.String())
			for line := range strings.Lines(b.String()) {
				if n := len([]rune(strings.TrimRight(line, "\n"))); n > width {
					t.Errorf("a line is %d characters, wider than %d: %q", n, width, line)
				}
			}

			var colored bytes.Buffer
			Settings(&colored, tc.s, "127.0.0.1:7777", Options{Color: true})
			if !strings.Contains(colored.String(), "\033[") {
				t.Error("no escape codes with color")
			}
		})
	}
}
