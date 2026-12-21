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

package gaebolg

import (
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
	"github.com/traffic-hunter/gaebolg/internal/monitor"
	"github.com/traffic-hunter/gaebolg/internal/stomp"
)

// startMonitor serves the monitor of srv on a free loopback port and returns its URL.
func startMonitor(t *testing.T, srv *Server) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.serveMonitor(ln)
	return "http://" + ln.Addr().String()
}

// getJSON sends a GET with token, if any, decodes a 200 answer into v, and returns the
// status.
func getJSON(t *testing.T, url, token string, v any) int {
	t.Helper()

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK && v != nil {
		if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode
}

func TestMonitorReportsTheServer(t *testing.T) {
	srv, addr, _ := start(t, Config{MonitorAddr: "127.0.0.1:0", MaxPendingBytes: 1 << 20})
	base := startMonitor(t, srv)

	a := connected(t, addr)
	a.subscribe("1", "/orders")
	b := connected(t, addr)
	b.write("SEND\ndestination:/orders\nreceipt:s\n\nhi\x00")
	b.expect(stomp.Receipt)
	a.expect(stomp.Message)

	var s monitor.Snapshot
	deadline := time.Now().Add(5 * time.Second)
	for {
		if getJSON(t, base+"/monitor/snapshot", "", &s) != http.StatusOK {
			t.Fatal("the snapshot was refused")
		}
		if s.Dispatch.Delivered == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the delivery was not counted: %+v", s.Dispatch)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if s.Server.Version == "" || s.Server.StartedAt.IsZero() || s.Server.Timestamp.Before(s.Server.StartedAt) {
		t.Errorf("server %+v, want a version and a start before the snapshot", s.Server)
	}
	if s.Runtime.Goroutines == 0 || s.Runtime.HeapAlloc == 0 {
		t.Errorf("runtime %+v, want it read", s.Runtime)
	}
	wantConns := monitor.Connections{Current: 2, Accepted: 2, Sessions: 2, Subscriptions: 1}
	if s.Connections != wantConns {
		t.Errorf("connections %+v, want %+v", s.Connections, wantConns)
	}
	wantDispatch := monitor.Dispatch{Received: 1, Queued: 1, Delivered: 1}
	if s.Dispatch != wantDispatch {
		t.Errorf("dispatch %+v, want %+v", s.Dispatch, wantDispatch)
	}
	wantQueue := monitor.Queue{Group: "default", Destination: "/orders", Subscribers: 1,
		MaxPendingBytes: 1 << 20, ResumePendingBytes: 3 << 18}
	if len(s.Queues) != 1 || s.Queues[0] != wantQueue {
		t.Errorf("queues %+v, want %+v", s.Queues, wantQueue)
	}

	var queues []monitor.Queue
	if code := getJSON(t, base+"/monitor/queues?group=default", "", &queues); code != http.StatusOK || len(queues) != 1 {
		t.Errorf("queues of the default group: status %d, %+v; want /orders", code, queues)
	}
	if code := getJSON(t, base+"/monitor/queues?group=bad!", "", nil); code != http.StatusBadRequest {
		t.Errorf("queues of an invalid group: status %d, want 400", code)
	}

	// An ERROR frame shows under its code.
	b.write("SEND\n\n\x00")
	b.expect(stomp.Error)
	deadline = time.Now().Add(5 * time.Second)
	for getJSON(t, base+"/monitor/snapshot", "", &s); s.Stomp.ErrorsSent["3200"] != 1; getJSON(t, base+"/monitor/snapshot", "", &s) {
		if time.Now().After(deadline) {
			t.Fatalf("errors sent %v, want one 3200", s.Stomp.ErrorsSent)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMonitorToken(t *testing.T) {
	srv, _, _ := start(t, Config{MonitorAddr: "127.0.0.1:0", MonitorToken: "s3cret"})
	base := startMonitor(t, srv)

	if code := getJSON(t, base+"/monitor/health", "", nil); code != http.StatusUnauthorized {
		t.Errorf("without the token: status %d, want 401", code)
	}
	if code := getJSON(t, base+"/monitor/health", "s3cret", nil); code != http.StatusOK {
		t.Errorf("with the token: status %d, want 200", code)
	}
}

// freeAddr returns a loopback address with a port nobody listens on.
func freeAddr(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func TestListenAndServeServesTheMonitor(t *testing.T) {
	monitorAddr := freeAddr(t)
	srv, err := New(Config{Addr: freeAddr(t), MonitorAddr: monitorAddr, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()

	url := "http://" + monitorAddr + "/monitor/health"
	var resp *http.Response
	for range 100 {
		if resp, err = http.Get(url); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("could not reach the monitor: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("health: status %d, want 200", resp.StatusCode)
	}

	shutdown(t, srv)
	if err := <-served; err != ErrServerClosed {
		t.Errorf("ListenAndServe returned %v, want ErrServerClosed", err)
	}
	if resp, err := http.Get(url); err == nil {
		resp.Body.Close()
		t.Error("the monitor still answers after Shutdown")
	}
}

func TestListenAndServeReportsABadMonitorAddress(t *testing.T) {
	addr := freeAddr(t)
	srv, err := New(Config{Addr: addr, MonitorAddr: "127.0.0.1:99999", Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.ListenAndServe(); err == nil || err == ErrServerClosed {
		t.Fatalf("ListenAndServe returned %v, want the listen error", err)
	}
	// The STOMP listener it opened first is closed again.
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the STOMP address is still taken: %v", err)
	}
	ln.Close()
}

// syncBuffer is a strings.Builder that several goroutines can write to.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestMonitorChangesTheSettings(t *testing.T) {
	var logged syncBuffer
	level := new(slog.LevelVar)
	srv, _, _ := start(t, Config{
		MonitorAddr:  "127.0.0.1:0",
		MonitorToken: "s3cret",
		LogLevel:     level,
		Logger:       slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: level})),
	})
	base := startMonitor(t, srv)

	body := `{"log":{"level":"debug"},"stomp":{"heartbeatReceive":"off","maxSubscriptions":5},
		"dispatch":{"maxPendingBytes":1000}}`
	req, err := http.NewRequest(http.MethodPatch, base+"/monitor/settings", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer s3cret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	var answer monitor.Settings
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		t.Fatal(err)
	}

	want := Settings{LogLevel: slog.LevelDebug, MaxFrameSize: 1 << 20, ConnectTimeout: 10 * time.Second,
		HeartbeatSend: time.Second, HeartbeatReceive: -1, MaxSubscriptions: 5,
		MaxPendingBytes: 1000, ResumePendingBytes: 750}
	if got := srv.Settings(); got != want {
		t.Errorf("Settings() = %+v, want %+v", got, want)
	}
	if answer != toMonitorSettings(want) {
		t.Errorf("the monitor answered %+v, want %+v", answer, toMonitorSettings(want))
	}

	var read monitor.Settings
	if code := getJSON(t, base+"/monitor/settings", "s3cret", &read); code != http.StatusOK || read != answer {
		t.Errorf("GET: status %d and %+v, want 200 and %+v", code, read, answer)
	}

	// The warning names the address the change came from.
	if s := logged.String(); !strings.Contains(s, `msg="settings changed" remote=127.0.0.1:`) ||
		!strings.Contains(s, `MaxSubscriptions="1000 -> 5"`) {
		t.Errorf("the log is\n%s\nwant a warning with the remote address and the change", s)
	}
}

func TestMonitorRefusesBadSettings(t *testing.T) {
	srv, _, _ := start(t, Config{MonitorAddr: "127.0.0.1:0", MonitorToken: "s3cret"})
	base := startMonitor(t, srv)
	before := srv.Settings()

	for _, body := range []string{
		`{"stomp":{"maxSubscriptions":-1}}`,
		`{"dispatch":{"maxPendingBytes":100,"resumePendingBytes":100}}`,
		// The test logger has no LevelVar, so the level is fixed.
		`{"log":{"level":"debug"}}`,
	} {
		req, err := http.NewRequest(http.MethodPatch, base+"/monitor/settings", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer s3cret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var answer map[string]string
		err = json.NewDecoder(resp.Body).Decode(&answer)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusBadRequest || !strings.HasPrefix(answer["error"], "gaebolg: ") {
			t.Errorf("%s: status %d and %v, want 400 and the server's error", body, resp.StatusCode, answer)
		}
	}
	if after := srv.Settings(); after != before {
		t.Errorf("the settings changed to %+v, want %+v", after, before)
	}
}

// sendJSON sends a request with token and body, decodes the answer into v, and returns the
// status.
func sendJSON(t *testing.T, method, url, token, body string, v any) int {
	t.Helper()

	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode
}

func TestMonitorChangesAQueue(t *testing.T) {
	var logged syncBuffer
	srv, _, _ := start(t, Config{
		MonitorAddr:  "127.0.0.1:0",
		MonitorToken: "s3cret",
		Logger:       slog.New(slog.NewTextHandler(&logged, nil)),
	})
	base := startMonitor(t, srv)
	orders := base + "/monitor/queues?group=b-team&destination=/orders"

	var errorAnswer map[string]string
	if code := sendJSON(t, http.MethodPost, base+"/monitor/queues/purge?destination=/orders", "s3cret", "",
		&errorAnswer); code != http.StatusNotFound || errorAnswer["error"] != monitor.ErrNoQueue.Error() {
		t.Errorf("a purge without subscribers: status %d and %v, want 404 and %q", code, errorAnswer, monitor.ErrNoQueue)
	}

	subscribeHolder(t, srv, "b-team", "/orders")
	if err := srv.gateway.Dispatch(dispatch.Message{Group: "b-team", Destination: "/orders", Body: []byte("abc")}); err != nil {
		t.Fatal(err)
	}

	var policy monitor.QueuePolicy
	if code := sendJSON(t, http.MethodPatch, orders, "s3cret", `{"paused":true,"maxPendingBytes":100}`,
		&policy); code != http.StatusOK || policy != (monitor.QueuePolicy{Paused: true, MaxPendingBytes: 100, ResumePendingBytes: 75}) {
		t.Errorf("PATCH: status %d and %+v, want 200 and the new policy", code, policy)
	}
	var queues []monitor.Queue
	getJSON(t, base+"/monitor/queues?group=b-team", "s3cret", &queues)
	want := monitor.Queue{Group: "b-team", Destination: "/orders", Subscribers: 1, Messages: 2, PendingBytes: 3,
		MaxPendingBytes: 100, ResumePendingBytes: 75, Paused: true, Custom: true}
	if len(queues) != 1 || queues[0] != want {
		t.Errorf("the queues are %+v, want %+v", queues, want)
	}

	var purged monitor.Purged
	if code := sendJSON(t, http.MethodPost, base+"/monitor/queues/purge?group=b-team&destination=/orders", "s3cret", "",
		&purged); code != http.StatusOK || purged != (monitor.Purged{Messages: 1, Bytes: 3}) {
		t.Errorf("purge: status %d and %+v, want 200 and one message of 3 bytes", code, purged)
	}

	if code := sendJSON(t, http.MethodDelete, orders, "s3cret", "", &policy); code != http.StatusOK || policy != (monitor.QueuePolicy{}) {
		t.Errorf("DELETE: status %d and %+v, want 200 and the settings, which have no limit", code, policy)
	}

	if code := sendJSON(t, http.MethodPatch, orders, "s3cret", `{"maxPendingBytes":-1}`, &errorAnswer); code != http.StatusBadRequest ||
		!strings.HasPrefix(errorAnswer["error"], "gaebolg: ") {
		t.Errorf("a bad policy: status %d and %v, want 400 and the server's error", code, errorAnswer)
	}

	// Each warning names the address the change came from.
	s := logged.String()
	for _, part := range []string{
		`msg="queue changed" remote=127.0.0.1:`, `group=b-team destination=/orders Paused="false -> true"`,
		`msg="queue purged" remote=127.0.0.1:`, `messages=1 bytes=3`,
		`msg="queue reset" remote=127.0.0.1:`,
	} {
		if !strings.Contains(s, part) {
			t.Errorf("the log has no %s:\n%s", part, s)
		}
	}
}

func TestMonitorRefusesAPatternForAQueue(t *testing.T) {
	srv, _, _ := start(t, Config{MonitorAddr: "127.0.0.1:0", MonitorToken: "s3cret"})
	base := startMonitor(t, srv)
	subscribeHolder(t, srv, "", "/orders/a")

	pattern := base + "/monitor/queues?destination=/orders/*"
	for _, r := range []struct{ method, url, body string }{
		{http.MethodPatch, pattern, `{"paused":true}`},
		{http.MethodDelete, pattern, ""},
		{http.MethodPost, base + "/monitor/queues/purge?destination=/orders/*", ""},
	} {
		var answer map[string]string
		if code := sendJSON(t, r.method, r.url, "s3cret", r.body, &answer); code != http.StatusBadRequest ||
			!strings.Contains(answer["error"], "is a pattern") {
			t.Errorf("%s %s: status %d and %v, want 400 and that it is a pattern", r.method, r.url, code, answer)
		}
	}
}

func TestMonitorCountsSendsToAPattern(t *testing.T) {
	srv, addr, _ := start(t, Config{MonitorAddr: "127.0.0.1:0"})
	base := startMonitor(t, srv)

	a := connected(t, addr)
	a.subscribe("1", "/orders/a")
	a.subscribe("2", "/orders/b")
	b := connected(t, addr)
	b.write("SEND\ndestination:/orders/*\nreceipt:s\n\nhi\x00")
	b.expect(stomp.Receipt)

	var s monitor.Snapshot
	if getJSON(t, base+"/monitor/snapshot", "", &s) != http.StatusOK {
		t.Fatal("the snapshot was refused")
	}
	if s.Dispatch.Received != 1 || s.Dispatch.Patterns != 1 || s.Dispatch.Queued != 2 {
		t.Errorf("dispatch %+v, want one message received, sent to a pattern, and queued twice", s.Dispatch)
	}
}
