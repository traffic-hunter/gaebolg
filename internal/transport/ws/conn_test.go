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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

var quiet = slog.New(slog.DiscardHandler)

// serveWS starts a server that upgrades connections and serves them with serve, and
// returns its address.
func serveWS(t *testing.T, serve func(context.Context, *Conn) error, opts Options) string {
	t.Helper()

	_, addr := startWS(t, serve, opts)
	return addr
}

// startWS is serveWS that also returns the server.
func startWS(t *testing.T, serve func(context.Context, *Conn) error, opts Options) (*transport.Server, string) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if opts.Logger == nil {
		opts.Logger = quiet
	}
	srv := transport.NewServer(NewHandler(serve, opts), transport.Options{Logger: quiet})
	go srv.Serve(ln)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	})
	return srv, ln.Addr().String()
}

// client is the client side of a WebSocket connection in a test.
type client struct {
	t    *testing.T
	conn net.Conn
	br   *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *client {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	return &client{t: t, conn: conn, br: bufio.NewReader(conn)}
}

// dialWS connects to addr and upgrades the connection.
func dialWS(t *testing.T, addr string) *client {
	t.Helper()

	c := dialRaw(t, addr)
	c.write([]byte(request("GET", "/", nil)))
	resp, err := http.ReadResponse(c.br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade answered with %d", resp.StatusCode)
	}
	return c
}

func (c *client) write(b []byte) {
	c.t.Helper()

	if _, err := c.conn.Write(b); err != nil {
		c.t.Fatal(err)
	}
}

// read reads one frame from the server, which must not be masked.
func (c *client) read() (opcode, string) {
	c.t.Helper()

	h, err := readHeader(c.br)
	if err != nil {
		c.t.Fatalf("reading a frame: %v", err)
	}
	if h.masked || !h.fin {
		c.t.Fatalf("got a frame with masked=%v fin=%v; the server sends neither", h.masked, h.fin)
	}
	payload := make([]byte, h.length)
	if _, err := io.ReadFull(c.br, payload); err != nil {
		c.t.Fatalf("reading a payload: %v", err)
	}
	return h.op, string(payload)
}

func (c *client) expect(op opcode, payload string) {
	c.t.Helper()

	gotOp, got := c.read()
	if gotOp != op || got != payload {
		c.t.Fatalf("got opcode %d %.40q, want opcode %d %.40q", gotOp, got, op, payload)
	}
}

// expectClosed reads a close frame with code, answers it, and then reads the end of the
// connection.
func (c *client) expectClosed(code uint16) {
	c.t.Helper()

	c.expectClose(code)
	c.write(frame(true, opClose, closePayload(code, "")))
	c.expectEOF()
}

// expectFailed reads a close frame with code and then the end of the connection, which
// the server closes without waiting for an answer.
func (c *client) expectFailed(code uint16) {
	c.t.Helper()

	c.expectClose(code)
	c.expectEOF()
}

func (c *client) expectClose(code uint16) {
	c.t.Helper()

	op, payload := c.read()
	if op != opClose || len(payload) < 2 || binary.BigEndian.Uint16([]byte(payload)) != code {
		c.t.Fatalf("got opcode %d %q, want a close frame with %d", op, payload, code)
	}
}

// expectOpen checks that the server neither sends anything nor closes the connection
// for a while.
func (c *client) expectOpen() {
	c.t.Helper()

	c.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	b, err := c.br.ReadByte()
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		c.t.Fatalf("got byte %#x, %v; want the connection open and quiet", b, err)
	}
	c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
}

func (c *client) expectEOF() {
	c.t.Helper()

	if b, err := c.br.ReadByte(); err != io.EOF {
		c.t.Fatalf("got byte %#x, %v; want the connection closed", b, err)
	}
}

// echo sends back whatever it reads, a read at a time, and reports the error that ended it.
func echo(ended chan<- error) func(context.Context, *Conn) error {
	return func(_ context.Context, c *Conn) error {
		buf := make([]byte, 64)
		for {
			n, err := c.Read(buf)
			if n > 0 {
				c.Send(append([]byte(nil), buf[:n]...))
			}
			if err != nil {
				ended <- err
				return err
			}
		}
	}
}

func TestReadAndSend(t *testing.T) {
	ended := make(chan error, 1)
	c := dialWS(t, serveWS(t, echo(ended), Options{}))

	c.write(frames(
		frame(false, opText, "hel"),
		frame(true, opPing, "p"),
		frame(true, opContinuation, "lo"),
	))
	c.expect(opText, "hel")
	c.expect(opPong, "p")
	c.expect(opText, "lo")

	c.write(frame(true, opBinary, "\xff\x00"))
	c.expect(opBinary, "\xff\x00")
}

func TestClientClose(t *testing.T) {
	ended := make(chan error, 1)
	c := dialWS(t, serveWS(t, echo(ended), Options{}))

	c.write(frame(true, opClose, closePayload(1001, "going away")))
	if op, payload := c.read(); op != opClose || payload != closePayload(1001, "going away") {
		t.Errorf("got opcode %d %q, want the close frame echoed", op, payload)
	}
	c.expectEOF()
	if err := <-ended; err != io.EOF {
		t.Errorf("Read returned %v, want io.EOF", err)
	}
}

func TestProtocolErrorClosesTheConnection(t *testing.T) {
	tests := []struct {
		name string
		in   []byte
		code uint16
	}{
		{"an unmasked frame", rawFrame(true, opText, false, "hi"), closeProtocolError},
		{"a text frame that is not UTF-8", frame(true, opText, "\xff"), closeInvalidPayload},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ended := make(chan error, 1)
			c := dialWS(t, serveWS(t, echo(ended), Options{}))

			c.write(tt.in)
			c.expectFailed(tt.code)
			var ce *closeError
			if err := <-ended; !errors.As(err, &ce) {
				t.Errorf("Read returned %v, want a close error", err)
			}
		})
	}
}

func TestSendPicksTextOrBinary(t *testing.T) {
	big := strings.Repeat("가", 30000)
	c := dialWS(t, serveWS(t, func(_ context.Context, c *Conn) error {
		c.Send([]byte("MESSAGE\n\nhi\x00"))
		c.Send([]byte("\n"))
		c.Send([]byte("a\xff"))
		c.Send([]byte("a"), []byte("b"), nil, []byte("c"))
		c.Send([]byte("\xea\xb0"), []byte("\x80"))
		c.Send([]byte("\xea\xb0"))
		c.TrySend([]byte(big))
		return nil
	}, Options{}))

	c.expect(opText, "MESSAGE\n\nhi\x00")
	c.expect(opText, "\n")
	c.expect(opBinary, "a\xff")
	c.expect(opText, "abc")
	c.expect(opText, "가")
	c.expect(opBinary, "\xea\xb0")
	c.expect(opText, big)
	c.expectClosed(closeNormal)
}

func TestNothingIsSentAfterClose(t *testing.T) {
	results := make(chan string, 1)
	c := dialWS(t, serveWS(t, func(_ context.Context, c *Conn) error {
		c.Send([]byte("last"))
		c.CloseAfterFlush()
		results <- fmt.Sprintf("TrySend %v, Send %v", c.TrySend([]byte("late")), c.Send([]byte("late")))
		return nil
	}, Options{}))

	c.expect(opText, "last")
	c.expectClosed(closeNormal)
	if got, want := <-results, "TrySend false, Send "+net.ErrClosed.Error(); got != want {
		t.Errorf("after CloseAfterFlush: %s, want %s", got, want)
	}
}

// Frames sent from several goroutines at once arrive whole.
func TestConcurrentSendsKeepFramesWhole(t *testing.T) {
	const senders, each = 8, 200
	c := dialWS(t, serveWS(t, func(_ context.Context, c *Conn) error {
		var wg sync.WaitGroup
		for i := range senders {
			wg.Go(func() {
				for j := range each {
					c.Send(fmt.Appendf(nil, "sender %d message %d %s", i, j, strings.Repeat("x", j)))
				}
			})
		}
		wg.Wait()
		return nil
	}, Options{}))

	next := make([]int, senders)
	for range senders * each {
		op, payload := c.read()
		var i, j int
		if _, err := fmt.Sscanf(payload, "sender %d message %d", &i, &j); err != nil || op != opText {
			t.Fatalf("got opcode %d %.60q", op, payload)
		}
		if j != next[i] || !bytes.HasSuffix([]byte(payload), bytes.Repeat([]byte("x"), j)) {
			t.Fatalf("got %.60q, want message %d of sender %d", payload, next[i], i)
		}
		next[i]++
	}
	c.expectClosed(closeNormal)
}

func TestRefusedUpgrade(t *testing.T) {
	called := make(chan struct{}, 1)
	addr := serveWS(t, func(context.Context, *Conn) error {
		called <- struct{}{}
		return nil
	}, Options{Path: "/stomp"})

	c := dialRaw(t, addr)
	c.write([]byte(request("GET", "/", nil)))
	resp, err := http.ReadResponse(c.br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status %d, want 404", resp.StatusCode)
	}
	c.expectEOF()

	select {
	case <-called:
		t.Error("the connection was served after a refused upgrade")
	default:
	}
}

func TestHandshakeTimeout(t *testing.T) {
	addr := serveWS(t, func(context.Context, *Conn) error {
		t.Error("the connection was served without an upgrade")
		return nil
	}, Options{HandshakeTimeout: 100 * time.Millisecond})

	c := dialRaw(t, addr)
	c.write([]byte("GET / HTTP/1.1\r\n"))
	start := time.Now()
	c.expectEOF()
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("closed after %v, want about 100ms", d)
	}
}

// After its close frame, the server reads on until the client answers with one.
func TestServerCloseWaitsForTheClient(t *testing.T) {
	c := dialWS(t, serveWS(t, func(_ context.Context, c *Conn) error {
		c.CloseAfterFlush()
		return nil
	}, Options{}))

	c.expectClose(closeNormal)
	c.write(frames(frame(true, opText, "late"), frame(true, opPing, "p")))
	c.expectOpen()

	start := time.Now()
	c.write(frame(true, opClose, closePayload(closeNormal, "")))
	c.expectEOF()
	if d := time.Since(start); d > time.Second {
		t.Errorf("closed %v after the client's close frame, want at once", d)
	}
}

// A client that never answers the close frame is cut off after closeWait.
func TestServerCloseGivesUp(t *testing.T) {
	// Registered before the server's cleanup, this runs after the server has shut down.
	saved := closeWait
	t.Cleanup(func() { closeWait = saved })
	closeWait = 200 * time.Millisecond

	c := dialWS(t, serveWS(t, func(_ context.Context, c *Conn) error {
		c.CloseAfterFlush()
		return nil
	}, Options{}))

	c.expectClose(closeNormal)
	start := time.Now()
	c.expectEOF()
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("closed after %v, want about %v", d, closeWait)
	}
}

func TestShutdownSendsGoingAway(t *testing.T) {
	ended := make(chan error, 1)
	srv, addr := startWS(t, echo(ended), Options{})
	c := dialWS(t, addr)
	c.write(frame(true, opText, "hi"))
	c.expect(opText, "hi")

	returned := make(chan error, 1)
	go func() { returned <- srv.Shutdown(context.Background()) }()

	c.expectClosed(closeGoingAway)
	if err := <-ended; err != io.EOF {
		t.Errorf("Read returned %v, want io.EOF", err)
	}
	select {
	case err := <-returned:
		if err != nil {
			t.Errorf("Shutdown returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("Shutdown did not return after the client answered")
	}
}
