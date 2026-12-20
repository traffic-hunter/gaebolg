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

package transport

import (
	"net"
	"sync"
	"time"
)

// Conn is one accepted connection.
type Conn struct {
	nc   net.Conn
	high int
	low  int

	mu           sync.Mutex // guards the six fields below
	pending      net.Buffers
	pendingBytes int
	writable     bool
	closing      bool
	closed       bool
	onShutdown   func()

	wake      chan struct{} // one slot; wakes the write goroutine
	done      chan struct{} // closed by Close
	closeOnce sync.Once
}

func newConn(nc net.Conn, high, low int) *Conn {
	return &Conn{
		nc:       nc,
		high:     high,
		low:      low,
		writable: true,
		wake:     make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
}

// Read reads from the connection. Only the goroutine running Handler.Serve calls it.
func (c *Conn) Read(p []byte) (int, error) {
	return c.nc.Read(p)
}

// SetReadDeadline sets the time after which Read stops waiting and fails with an error that
// wraps os.ErrDeadlineExceeded. The zero time means Read waits without a limit.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.nc.SetReadDeadline(t)
}

// TrySend queues b for writing and returns at once.
// It returns false without queueing when the connection is closed
// or the queue is over the high watermark.
func (c *Conn) TrySend(b ...[]byte) bool {
	return c.enqueue(b, false)
}

// Send queues b for writing even when the queue is over the high watermark.
// The caller must not modify b afterwards.
func (c *Conn) Send(b ...[]byte) error {
	if !c.enqueue(b, true) {
		return net.ErrClosed
	}
	return nil
}

// Writable reports whether TrySend would accept data now.
func (c *Conn) Writable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writable && !c.closed
}

// queued returns the bytes in the send queue and whether TrySend would take more.
func (c *Conn) queued() (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pendingBytes, c.writable
}

// RemoteAddr returns the address of the peer.
func (c *Conn) RemoteAddr() net.Addr {
	return c.nc.RemoteAddr()
}

// Done is closed when the connection is closed.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

func (c *Conn) CloseAfterFlush() {
	c.mu.Lock()

	c.closing = true

	c.mu.Unlock()

	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// OnShutdown makes Server.Shutdown call f for this connection in place of
// CloseAfterFlush, so a protocol can say goodbye first. f must close the connection,
// and must not block.
func (c *Conn) OnShutdown(f func()) {
	c.mu.Lock()
	c.onShutdown = f
	c.mu.Unlock()
}

// shutdown closes the connection the way OnShutdown asked for.
func (c *Conn) shutdown() {
	c.mu.Lock()
	f := c.onShutdown
	c.mu.Unlock()

	if f == nil {
		f = c.CloseAfterFlush
	}
	f()
}

// Close closes the connection and drops what is still queued.
func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()

		close(c.done)
		err = c.nc.Close()
	})
	return err
}

func (c *Conn) enqueue(b [][]byte, force bool) bool {
	c.mu.Lock()
	if c.closing || c.closed || (!force && !c.writable) {
		c.mu.Unlock()
		return false
	}
	for _, p := range b {
		c.pending = append(c.pending, p)
		c.pendingBytes += len(p)
	}
	if c.pendingBytes >= c.high {
		c.writable = false
	}
	c.mu.Unlock()

	// Leave one wake-up signal; if one is already waiting, that is enough.
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return true
}

func (c *Conn) writeLoop() {
	for {
		select {
		case <-c.done:
			return
		case <-c.wake:
		}

		c.mu.Lock()
		batch := c.pending
		c.pending = nil
		c.mu.Unlock()

		// The socket write happens outside the lock, so senders never wait on a slow peer.
		n, err := batch.WriteTo(c.nc)

		c.mu.Lock()
		c.pendingBytes -= int(n)
		if !c.writable && c.pendingBytes <= c.low {
			c.writable = true
		}
		flushed := c.closing && len(c.pending) == 0
		c.mu.Unlock()

		if flushed || err != nil {
			c.Close()
			return
		}
	}
}
