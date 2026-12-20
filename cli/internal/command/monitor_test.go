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

package command

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

// fakeMonitor serves snapshots whose clock moves one second and whose received counter
// grows by 100 with each request.
type fakeMonitor struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests int
	auth     string
	query    string
	frames   chan struct{} // gets a value for each snapshot served
}

func newFakeMonitor(t *testing.T) *fakeMonitor {
	t.Helper()
	f := &fakeMonitor{frames: make(chan struct{}, 100)}
	started := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		n := f.requests
		f.requests++
		f.auth = r.Header.Get("Authorization")
		f.query = r.URL.RawQuery
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/monitor/snapshot":
			_ = json.NewEncoder(w).Encode(client.Snapshot{
				Server:   client.Server{Version: "v0.3.0", StartedAt: started, Timestamp: started.Add(time.Duration(n) * time.Second)},
				Dispatch: client.Dispatch{Received: uint64(100 * n)},
				Queues:   []client.Queue{{Group: "default", Destination: "/orders", Messages: 3}},
			})
			f.frames <- struct{}{}
		case "/monitor/queues":
			_ = json.NewEncoder(w).Encode([]client.Queue{
				{Group: "team-a", Destination: "/prices", Messages: 9},
				{Group: "default", Destination: "/orders", Messages: 3},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeMonitor) last() (auth, query string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.auth, f.query
}

// unreachable returns an address nothing listens on.
func unreachable(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func TestMonitorOnce(t *testing.T) {
	f := newFakeMonitor(t)

	code, out, errOut := run("monitor", "--addr", f.srv.URL, "--once")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	for _, want := range []string{"Gaebolg Monitor", "v0.3.0", "/orders", "view=overview"} {
		if !strings.Contains(out, want) {
			t.Errorf("output does not hold %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "\033[") {
		t.Errorf("escape codes in output that is not a terminal:\n%q", out)
	}
	if strings.Count(out, "Gaebolg Monitor") != 1 {
		t.Errorf("--once wrote more than one frame:\n%s", out)
	}
}

func TestMonitorIsTheDefault(t *testing.T) {
	f := newFakeMonitor(t)

	code, out, errOut := run("--addr", f.srv.URL, "--once", "--view", "runtime")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if !strings.Contains(out, "view=runtime") {
		t.Errorf("no runtime view without a command:\n%s", out)
	}
}

func TestMonitorRepeatsUntilCanceled(t *testing.T) {
	f := newFakeMonitor(t)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for range 3 {
			<-f.frames
		}
		cancel()
	}()

	done := make(chan struct{})
	var code int
	var out, errOut string
	go func() {
		code, out, errOut = runContext(ctx, "monitor", "--addr", f.srv.URL, "--interval", "10ms")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("monitor did not stop when its context was canceled")
	}

	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	frames := strings.Split(out, "Gaebolg Monitor")[1:]
	if len(frames) < 2 {
		t.Fatalf("%d frames, want at least 2", len(frames))
	}
	// The first frame has nothing to compare with; the next ones have a rate.
	first, rest := frames[0], strings.Join(frames[1:], "")
	if !strings.Contains(first, "received                0            -") {
		t.Errorf("first frame has a rate:\n%s", first)
	}
	if !strings.Contains(rest, "100.0") {
		t.Errorf("later frames have no rate:\n%s", rest)
	}
	if strings.Contains(out, "unreachable") {
		t.Errorf("a canceled request was shown as an error:\n%s", out)
	}
}

func TestMonitorUnreachable(t *testing.T) {
	code, out, errOut := run("monitor", "--addr", unreachable(t), "--once")
	if code != 1 {
		t.Errorf("exit status %d, want 1", code)
	}
	if !strings.Contains(out, "unreachable") {
		t.Errorf("output does not say the monitor is unreachable:\n%s", out)
	}
	if errOut == "" {
		t.Error("nothing on stderr")
	}
}

func TestMonitorKeepsTryingAnUnreachableServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	code, out, _ := runContext(ctx, "monitor", "--addr", unreachable(t), "--interval", "10ms")
	if code != 0 {
		t.Errorf("exit status %d, want 0", code)
	}
	if n := strings.Count(out, "unreachable"); n < 2 {
		t.Errorf("tried %d times, want at least 2", n)
	}
}

func TestToken(t *testing.T) {
	f := newFakeMonitor(t)

	t.Setenv("GAEBOLG_MONITOR_TOKEN", "from-env")
	if code, _, errOut := run("--addr", f.srv.URL, "--once"); code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if auth, _ := f.last(); auth != "Bearer from-env" {
		t.Errorf("Authorization %q, want the token from the environment", auth)
	}

	if code, _, errOut := run("--addr", f.srv.URL, "--once", "--token", "from-flag"); code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if auth, _ := f.last(); auth != "Bearer from-flag" {
		t.Errorf("Authorization %q, want the token from the flag", auth)
	}
}

func TestMonitorRefusesBadFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"no interval", []string{"--interval", "0s"}, "interval"},
		{"no timeout", []string{"--timeout", "0s"}, "timeout"},
		{"unknown view", []string{"--view", "jvm"}, `view "jvm"`},
		{"bad group", []string{"--group", "team a"}, `group "team a"`},
		{"unknown flag", []string{"--nope"}, "--nope"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, _, errOut := run(append([]string{"monitor", "--addr", unreachable(t)}, tc.args...)...)
			if code != 2 {
				t.Errorf("exit status %d, want 2", code)
			}
			if !strings.Contains(errOut, tc.want) {
				t.Errorf("stderr %q does not mention %s", errOut, tc.want)
			}
		})
	}
}

func TestQueueList(t *testing.T) {
	f := newFakeMonitor(t)

	code, out, errOut := run("queue", "list", "--addr", f.srv.URL)
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if strings.Index(out, "/orders") > strings.Index(out, "/prices") {
		t.Errorf("queues are not sorted by group:\n%s", out)
	}
	if strings.Contains(out, "Gaebolg Monitor") {
		t.Errorf("queue list printed the dashboard header:\n%s", out)
	}
	if _, query := f.last(); query != "" {
		t.Errorf("query %q without a group", query)
	}

	if code, _, errOut := run("queue", "list", "--addr", f.srv.URL, "--group", "team-a"); code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if _, query := f.last(); query != "group=team-a" {
		t.Errorf("query %q, want group=team-a", query)
	}
}

func TestQueueListErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"a valid bearer token is required"}`))
	}))
	t.Cleanup(srv.Close)

	code, _, errOut := run("queue", "list", "--addr", srv.URL)
	if code != 1 {
		t.Errorf("exit status %d, want 1", code)
	}
	if !strings.Contains(errOut, "a valid bearer token is required") {
		t.Errorf("stderr %q does not give the server's reason", errOut)
	}
	if strings.Contains(errOut, "--help") {
		t.Errorf("stderr %q points to --help for an error that is not a usage error", errOut)
	}

	code, _, errOut = run("queue", "list", "--addr", srv.URL, "--group", "team a")
	if code != 2 {
		t.Errorf("exit status %d for a bad group, want 2", code)
	}
	if !strings.Contains(errOut, `group "team a"`) {
		t.Errorf("stderr %q does not name the group", errOut)
	}
}

func TestQueueNeedsASubcommand(t *testing.T) {
	code, out, _ := run("queue")
	if code != 0 {
		t.Errorf("exit status %d, want 0", code)
	}
	if !strings.Contains(out, "list") {
		t.Errorf("queue alone does not show its subcommands:\n%s", out)
	}
}
