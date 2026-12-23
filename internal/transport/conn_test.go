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
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// floodHandler queues 16 KiB chunks until TrySend stays refused,
// then waits for the connection to become writable again.
type floodHandler struct {
	refused  chan int
	drained  chan struct{}
	writable chan bool
}

func (h floodHandler) Serve(ctx context.Context, c *transport.Conn) error {
	chunk := make([]byte, 16<<10)
	sent := 0
	// A refusal that clears by itself only means the write goroutine was behind.
	// Keep going until TrySend stays refused, which needs a peer that is not reading.
	lastAccepted := time.Now()
	for time.Since(lastAccepted) < 200*time.Millisecond {
		if c.TrySend(chunk) {
			sent++
			lastAccepted = time.Now()
		} else {
			time.Sleep(time.Millisecond)
		}
	}
	h.refused <- sent

	<-h.drained
	deadline := time.Now().Add(5 * time.Second)
	for !c.Writable() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	h.writable <- c.Writable()
	return nil
}

func TestTrySendRefusesWhenPeerDoesNotRead(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := floodHandler{
		refused:  make(chan int),
		drained:  make(chan struct{}),
		writable: make(chan bool),
	}
	go transport.NewServer(h, transport.Options{}).Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	sent := <-h.refused
	t.Logf("TrySend refused after %d chunks of 16 KiB", sent)

	go io.Copy(io.Discard, conn)
	close(h.drained)

	if !<-h.writable {
		t.Fatal("conn did not become writable after the peer started reading")
	}
}

// flushHandler queues size bytes, calls CloseAfterFlush,
// and waits for the connection to close.
type flushHandler struct {
	size int
}

func (h flushHandler) Serve(ctx context.Context, c *transport.Conn) error {
	if err := c.Send(make([]byte, h.size)); err != nil {
		return err
	}
	c.CloseAfterFlush()
	// Must be refused; if it is queued, the peer reads more than size bytes.
	// Send, because TrySend would be refused by the watermark anyway.
	c.Send([]byte("late"))

	// Returning now would run the server's Close, which drops the queue.
	<-c.Done()
	return nil
}

func TestCloseAfterFlushDeliversQueuedBytes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	const size = 1 << 20
	go transport.NewServer(flushHandler{size: size}, transport.Options{}).Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != size {
		t.Fatalf("read %d bytes, want %d", len(got), size)
	}
}

// racingHandler calls TrySend while another goroutine calls CloseAfterFlush,
// and reports how many one-byte sends were accepted.
type racingHandler struct {
	accepted chan int
}

func (h racingHandler) Serve(ctx context.Context, c *transport.Conn) error {
	go c.CloseAfterFlush()

	accepted := 0
	for i := 0; i < 1000; i++ {
		if c.TrySend([]byte{'x'}) {
			accepted++
		}
	}
	<-c.Done()
	h.accepted <- accepted
	return nil
}

func TestCloseAfterFlushDeliversWhatTrySendAccepted(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := racingHandler{accepted: make(chan int, 1)}
	go transport.NewServer(h, transport.Options{}).Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close() // the server waits for it
	if accepted := <-h.accepted; len(got) != accepted {
		t.Fatalf("read %d bytes, but TrySend accepted %d", len(got), accepted)
	}
}
