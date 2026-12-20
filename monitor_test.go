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
	"net"
	"net/http"
	"testing"
	"time"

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
