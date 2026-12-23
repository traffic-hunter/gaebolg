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

package transport_test

import (
	"context"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// shutdown calls srv.Shutdown and fails the test if it does not return in time.
func shutdown(t *testing.T, srv *transport.Server) {
	t.Helper()

	returned := make(chan error, 1)
	go func() { returned <- srv.Shutdown(context.Background()) }()

	select {
	case err := <-returned:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return")
	}
}

// idleHandler reports that it started, then reads until the connection closes.
type idleHandler struct {
	started chan struct{}
}

func (h idleHandler) Serve(ctx context.Context, c *transport.Conn) error {
	h.started <- struct{}{}
	_, err := io.Copy(io.Discard, c)
	return err
}

func TestShutdownClosesListenerAndConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	const n = 50
	h := idleHandler{started: make(chan struct{}, n)}
	srv := transport.NewServer(h, transport.Options{})
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	conns := make([]net.Conn, n)
	for i := range conns {
		conns[i], err = net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conns[i].Close()
	}
	for range n {
		<-h.started
	}

	shutdown(t, srv)

	select {
	case err := <-served:
		if err == nil {
			t.Fatal("Serve returned nil after Shutdown")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after Shutdown")
	}
	for i, conn := range conns {
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("conn %d: read returned %v, want io.EOF", i, err)
		}
	}
	if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("dial succeeded after Shutdown")
	}
}

// slowHandler reads until the connection closes, then takes a while to return.
type slowHandler struct {
	started  chan struct{}
	finished *atomic.Int32
}

func (h slowHandler) Serve(ctx context.Context, c *transport.Conn) error {
	h.started <- struct{}{}
	io.Copy(io.Discard, c)
	time.Sleep(100 * time.Millisecond)
	h.finished.Add(1)
	return nil
}

func TestShutdownWaitsForHandlers(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	const n = 10
	h := slowHandler{started: make(chan struct{}, n), finished: new(atomic.Int32)}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)

	for range n {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
	}
	for range n {
		<-h.started
	}

	shutdown(t, srv)

	if got := h.finished.Load(); got != n {
		t.Fatalf("Shutdown returned after %d of %d handlers finished", got, n)
	}
}

// stuckHandler queues more than a peer that is not reading can take,
// so CloseAfterFlush alone never closes the connection.
type stuckHandler struct {
	started  chan struct{}
	finished chan struct{}
}

func (h stuckHandler) Serve(ctx context.Context, c *transport.Conn) error {
	c.Send(make([]byte, 8<<20))
	h.started <- struct{}{}
	io.Copy(io.Discard, c)
	close(h.finished)
	return nil
}

func TestShutdownClosesStuckConnectionsWhenContextExpires(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := stuckHandler{started: make(chan struct{}, 1), finished: make(chan struct{})}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	<-h.started

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	returned := make(chan error, 1)
	go func() { returned <- srv.Shutdown(ctx) }()

	select {
	case err := <-returned:
		if err != context.DeadlineExceeded {
			t.Fatalf("Shutdown returned %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after its context expired")
	}

	select {
	case <-h.finished:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after Shutdown gave up waiting")
	}
}

// waitingHandler never reads; it returns only when its context is cancelled.
type waitingHandler struct {
	started chan struct{}
}

func (h waitingHandler) Serve(ctx context.Context, c *transport.Conn) error {
	h.started <- struct{}{}
	<-ctx.Done()
	return ctx.Err()
}

func TestShutdownCancelsHandlerContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := waitingHandler{started: make(chan struct{}, 1)}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	<-h.started

	// The handler is not reading, so closing the connection does not end it.
	// Shutdown returns only if the handler sees its context cancelled.
	shutdown(t, srv)
}

func TestServeAfterShutdownReturnsAtOnce(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srv := transport.NewServer(idleHandler{started: make(chan struct{}, 1)}, transport.Options{})
	shutdown(t, srv)
	shutdown(t, srv) // a second call has nothing left to close

	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	select {
	case err := <-served:
		if err == nil {
			t.Fatal("Serve returned nil after Shutdown")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after Shutdown")
	}
	if conn, err := net.Dial("tcp", ln.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("dial succeeded after Shutdown")
	}
}

// settledGoroutines returns the goroutine count once it has stopped changing,
// so goroutines still exiting from earlier tests are not counted.
func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for same := 0; same < 10; {
		time.Sleep(10 * time.Millisecond)
		if now := runtime.NumGoroutine(); now == n {
			same++
		} else {
			n, same = now, 0
		}
	}
	return n
}

func TestShutdownDoesNotWaitForIdleClients(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := idleHandler{started: make(chan struct{}, 1)}
	srv := transport.NewServer(h, transport.Options{LingerTimeout: time.Minute})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	<-h.started

	shutdown(t, srv)
}

func TestShutdownLeavesNoGoroutines(t *testing.T) {
	before := settledGoroutines()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	const n = 50
	h := idleHandler{started: make(chan struct{}, n)}
	srv := transport.NewServer(h, transport.Options{})
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	conns := make([]net.Conn, n)
	for i := range conns {
		conns[i], err = net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
	}
	for range n {
		<-h.started
	}
	if during := runtime.NumGoroutine(); during < before+2*n {
		t.Fatalf("%d goroutines while serving %d connections, want at least %d", during, n, before+2*n)
	}

	// Half the connections end because the peer left, the rest because of Shutdown.
	for _, conn := range conns[:n/2] {
		conn.Close()
	}
	shutdown(t, srv)
	<-served
	for _, conn := range conns[n/2:] {
		conn.Close()
	}

	// The write goroutines end a moment after Shutdown returns.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		stacks := make([]byte, 1<<20)
		stacks = stacks[:runtime.Stack(stacks, true)]
		t.Fatalf("%d goroutines after Shutdown, %d before the server started\n%s", after, before, stacks)
	}
}

// goodbyeHandler says goodbye when the server shuts down, then closes the connection.
type goodbyeHandler struct {
	started chan struct{}
}

func (h goodbyeHandler) Serve(ctx context.Context, c *transport.Conn) error {
	c.OnShutdown(func() {
		c.Send([]byte("bye"))
		c.CloseAfterFlush()
	})
	h.started <- struct{}{}
	_, err := io.Copy(io.Discard, c)
	return err
}

func TestShutdownCallsOnShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := goodbyeHandler{started: make(chan struct{}, 1)}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	<-h.started

	shutdown(t, srv)

	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "bye" {
		t.Fatalf("read %q, %v; want \"bye\" and then the end of the connection", got, err)
	}
}
