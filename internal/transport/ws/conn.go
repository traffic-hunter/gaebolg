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

package ws

import (
	"bufio"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// Conn is one WebSocket connection after the upgrade. It has the methods of
// transport.Conn, so code written for one works on the other.
type Conn struct {
	c  *transport.Conn
	rd reader

	mu        sync.Mutex // guards closeSent, and keeps frames from different senders whole
	closeSent bool
}

func newConn(c *transport.Conn, br *bufio.Reader) *Conn {
	wc := &Conn{c: c}
	wc.rd = reader{r: br, control: wc.control}
	return wc
}

// Read reads the payloads of the client's data frames as one stream: a message boundary
// is not marked. It returns io.EOF after the client's close frame. A client that breaks
// the protocol gets a close frame with the reason, and Read returns the error.
func (c *Conn) Read(p []byte) (int, error) {
	n, err := c.rd.Read(p)
	var ce *closeError
	if errors.As(err, &ce) {
		c.closeWith(binary.BigEndian.AppendUint16(nil, ce.code))
	}
	return n, err
}

// control answers a ping with a pong and a close frame with a close frame.
func (c *Conn) control(op opcode, payload []byte) {
	switch op {
	case opPing:
		c.write(true, opPong, [][]byte{payload})
	case opClose:
		// Echoing the payload sends back the status code the client gave.
		c.closeWith(payload)
	}
}

// TrySend queues b as one message and returns at once, like transport.Conn.TrySend. The
// message is a text message when b is UTF-8 and a binary one otherwise.
func (c *Conn) TrySend(b ...[]byte) bool {
	return c.write(false, dataOpcode(b), b)
}

// Send queues b as one message even when the queue is over its high watermark, like
// transport.Conn.Send.
func (c *Conn) Send(b ...[]byte) error {
	if !c.write(true, dataOpcode(b), b) {
		return net.ErrClosed
	}
	return nil
}

// CloseAfterFlush sends a close frame after what is queued and then closes the
// connection, like transport.Conn.CloseAfterFlush.
func (c *Conn) CloseAfterFlush() {
	c.closeWith(binary.BigEndian.AppendUint16(nil, closeNormal))
}

// Done is closed when the connection is closed.
func (c *Conn) Done() <-chan struct{} {
	return c.c.Done()
}

// SetReadDeadline sets the time after which Read fails, like
// transport.Conn.SetReadDeadline. Control frames do not move it.
func (c *Conn) SetReadDeadline(t time.Time) error {
	return c.c.SetReadDeadline(t)
}

// RemoteAddr returns the address of the peer.
func (c *Conn) RemoteAddr() net.Addr {
	return c.c.RemoteAddr()
}

// closeWith sends a close frame with payload, unless one was sent already, and closes the
// connection once it is written.
func (c *Conn) closeWith(payload []byte) {
	c.write(true, opClose, [][]byte{payload})
	c.c.CloseAfterFlush()
}

// write queues b as the payload of one frame. Nothing is written after a close frame.
func (c *Conn) write(force bool, op opcode, b [][]byte) bool {
	n := 0
	for _, p := range b {
		n += len(p)
	}
	frame := make([][]byte, 0, len(b)+1)
	frame = append(frame, appendHeader(make([]byte, 0, maxHeaderSize), op, n))
	frame = append(frame, b...)

	// The header and the payload go in with one call under the lock, so a frame from
	// another goroutine cannot land between them or after the close frame.
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closeSent {
		return false
	}
	if op == opClose {
		c.closeSent = true
	}
	if force {
		return c.c.Send(frame...) == nil
	}
	return c.c.TrySend(frame...)
}

// dataOpcode returns opText when b is UTF-8 and opBinary otherwise. A STOMP body may hold
// any bytes, but a text message must be UTF-8.
func dataOpcode(b [][]byte) opcode {
	var u utf8Checker
	for _, p := range b {
		if !u.write(p) {
			return opBinary
		}
	}
	if !u.complete() {
		return opBinary
	}
	return opText
}
