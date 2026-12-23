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

package stomp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// startServer serves STOMP sessions with opts on a free loopback port and returns the
// address. The server is shut down when the test ends.
func startServer(t *testing.T, opts Options) string {
	t.Helper()

	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := transport.NewServer(NewHandler(opts), transport.Options{Logger: opts.Logger})
	go srv.Serve(ln)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return ln.Addr().String()
}

// client is the test's end of a connection. It writes frames as text and reads them with
// a Decoder.
type client struct {
	t    *testing.T
	conn net.Conn
	d    *Decoder
}

// dial connects to addr. Every read and write on the connection fails after five seconds,
// so a test that waits for a frame the server never sends fails instead of hanging.
func dial(t *testing.T, addr string) *client {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	return &client{t: t, conn: conn, d: NewDecoder(conn)}
}

func (c *client) write(s string) {
	c.t.Helper()

	if _, err := io.WriteString(c.conn, s); err != nil {
		c.t.Fatal(err)
	}
}

// read returns the next frame, heartbeats included.
func (c *client) read() Frame {
	c.t.Helper()

	f, err := c.d.ReadFrame()
	if err != nil {
		c.t.Fatalf("ReadFrame: %v", err)
	}
	return f
}

// connect sends a CONNECT frame for STOMP 1.2 with the given extra header lines and
// returns the CONNECTED frame.
func (c *client) connect(headers ...string) Frame {
	c.t.Helper()

	c.write("CONNECT\naccept-version:1.2\n" + lines(headers) + "\n\x00")
	f := c.read()
	if f.Command != Connected {
		c.t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
	}
	return f
}

// lines joins header lines, each ended by a line feed.
func lines(headers []string) string {
	var b strings.Builder
	for _, h := range headers {
		b.WriteString(h + "\n")
	}
	return b.String()
}

// expectError reads an ERROR frame, checks its message header and body, and checks that
// the server then closes the connection.
func (c *client) expectError(message, detail string) Frame {
	c.t.Helper()

	f := c.readError(message, detail)
	c.expectClosed()
	return f
}

// readError reads an ERROR frame and checks its message header and body.
func (c *client) readError(message, detail string) Frame {
	c.t.Helper()

	f := c.read()
	if f.Command != Error {
		c.t.Fatalf("got %s %v %q, want ERROR", f.Command, f.Headers, f.Body)
	}
	checkHeader(c.t, f, "message", message)
	checkHeader(c.t, f, "content-type", "text/plain")
	checkHeader(c.t, f, "content-length", strconv.Itoa(len(f.Body)))
	if string(f.Body) != detail {
		c.t.Errorf("ERROR body is %q, want %q", f.Body, detail)
	}
	return f
}

// expectClosed checks that the server closed the connection without sending more, and
// closes it in turn, as a client does.
func (c *client) expectClosed() {
	c.t.Helper()

	f, err := c.d.ReadFrame()
	if err != io.EOF {
		c.t.Fatalf("ReadFrame returned %v %v, want io.EOF", f, err)
	}
	c.conn.Close()
}

func checkHeader(t *testing.T, f Frame, name HeaderName, want string) {
	t.Helper()

	got, ok := f.Header(name)
	if !ok {
		t.Errorf("%s frame has no %s header; headers are %v", f.Command, name, f.Headers)
	} else if got != want {
		t.Errorf("%s header of the %s frame is %q, want %q", name, f.Command, got, want)
	}
}

func checkNoHeader(t *testing.T, f Frame, name HeaderName) {
	t.Helper()

	if got, ok := f.Header(name); ok {
		t.Errorf("%s frame has the header %s:%s, want none", f.Command, name, got)
	}
}

func TestConnectGetsConnected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"CONNECT", "STOMP", "connect"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.write(command + "\naccept-version:1.2\nhost:localhost\n\n\x00")

			f := c.read()
			if f.Command != Connected {
				t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
			}
			checkHeader(t, f, "version", "1.2")
			checkHeader(t, f, "server", "gaebolg")
			checkHeader(t, f, "heart-beat", "1000,1000")
			if len(f.Body) != 0 {
				t.Errorf("CONNECTED has the body %q, want none", f.Body)
			}
			if id, _ := f.Header("session"); !sessionIDPattern.MatchString(id) {
				t.Errorf("session header is %q, want 13 random base32 characters", id)
			}
		})
	}
}

func TestConnectedCarriesTheConfiguredValues(t *testing.T) {
	addr := startServer(t, Options{
		ServerName:       "broker-7",
		HeartbeatSend:    2 * time.Second,
		HeartbeatReceive: -1,
	})

	f := dial(t, addr).connect()
	checkHeader(t, f, "server", "broker-7")
	checkHeader(t, f, "heart-beat", "2000,0")
}

func TestEverySessionHasItsOwnID(t *testing.T) {
	addr := startServer(t, Options{})

	first, _ := dial(t, addr).connect().Header("session")
	second, _ := dial(t, addr).connect().Header("session")
	if first == second {
		t.Errorf("two connections got the same session id %q", first)
	}
}

func TestConnectChecksTheVersion(t *testing.T) {
	addr := startServer(t, Options{})

	accepted := []string{"1.2", "1.0,1.1,1.2", "1.2,1.1", "1.1, 1.2"}
	for _, accept := range accepted {
		t.Run("accepts "+accept, func(t *testing.T) {
			c := dial(t, addr)
			c.write("CONNECT\naccept-version:" + accept + "\n\n\x00")
			if f := c.read(); f.Command != Connected {
				t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
			}
		})
	}

	rejected := []string{"1.1", "1.0,1.1", "1.20", "2.0", ""}
	for _, accept := range rejected {
		t.Run("rejects "+accept, func(t *testing.T) {
			c := dial(t, addr)
			c.write("CONNECT\naccept-version:" + accept + "\n\n\x00")
			f := c.expectError("2002 Unsupported version", "Server speaks STOMP 1.2, client accepts "+accept)
			checkHeader(t, f, "version", "1.2")
		})
	}

	// A client that sends no accept-version header speaks 1.0.
	t.Run("rejects a missing header", func(t *testing.T) {
		c := dial(t, addr)
		c.write("CONNECT\n\n\x00")
		f := c.expectError("2002 Unsupported version", "Server speaks STOMP 1.2, client accepts 1.0")
		checkHeader(t, f, "version", "1.2")
	})
}

func TestFrameBeforeConnectIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	// MESSAGE is a frame only a server sends, but before CONNECT the answer is the same.
	for _, command := range []string{"SEND", "SUBSCRIBE", "DISCONNECT", "MESSAGE"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.write(command + "\ndestination:/queue/a\n\nhello\x00")
			c.expectError("2000 Not connected", "CONNECT must be the first frame.")
		})
	}
}

func TestHeartbeatBeforeConnectIsIgnored(t *testing.T) {
	addr := startServer(t, Options{})

	c := dial(t, addr)
	c.write("\n\r\n\n")
	c.connect()
}

func TestSecondConnectIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"CONNECT", "STOMP"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\naccept-version:1.2\n\n\x00")
			c.expectError("2001 Already connected", "CONNECT was already accepted on this connection.")
		})
	}
}

func TestServerOnlyCommandIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"CONNECTED", "MESSAGE", "RECEIPT", "ERROR"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\n\n\x00")
			c.expectError("2101 Invalid frame", "A client cannot send "+command+".")
		})
	}
}

func TestBrokenFrameIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	frames := map[string]string{
		"unknown command":        "HELLO\n\n\x00",
		"header without a colon": "CONNECT\naccept-version\n\n\x00",
		"bad content-length":     "CONNECT\ncontent-length:x\n\n\x00",
	}
	for name, frame := range frames {
		t.Run(name+" before CONNECT", func(t *testing.T) {
			c := dial(t, addr)
			c.write(frame)
			c.expectError("2101 Invalid frame", "The frame could not be parsed.")
		})
		t.Run(name+" after CONNECT", func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(frame)
			c.expectError("2101 Invalid frame", "The frame could not be parsed.")
		})
	}
}

func TestErrorFrameSurvivesFramesTheServerNeverReads(t *testing.T) {
	addr := startServer(t, Options{})
	c := dial(t, addr)
	c.connect()

	// The SEND frames after the broken one are still unread when the server closes.
	c.write("HELLO\n\n\x00" + strings.Repeat("SEND\ndestination:/orders\n\nhello\x00", 2000))
	time.Sleep(200 * time.Millisecond)
	c.expectError("2101 Invalid frame", "The frame could not be parsed.")
}

func TestFrameOverTheLimitIsRejected(t *testing.T) {
	addr := startServer(t, Options{MaxFrameSize: 256})

	c := dial(t, addr)
	c.connect()
	c.write("SEND\ndestination:/queue/a\n\n" + strings.Repeat("x", 256) + "\x00")
	c.expectError("2100 Frame too large", "A frame can be at most 256 bytes.")
}

func TestTooManyHeadersAreRejected(t *testing.T) {
	c := dial(t, startServer(t, Options{}))
	c.connect()

	c.write("SEND\ndestination:/orders\n")
	for i := range MaxHeaders {
		c.write(fmt.Sprintf("x-%d:1\n", i))
	}
	c.write("\n\x00")
	c.expectError("2100 Frame too large", "A frame can have at most 100 headers.")
}

func TestDefaultFrameLimitIsOneMebibyte(t *testing.T) {
	addr := startServer(t, Options{})

	// The frame is a megabyte of body after a short head, so it fits under 1 MiB only if
	// the limit is the server's and not the decoder's 64 KiB.
	c := dial(t, addr)
	c.connect()
	go io.WriteString(c.conn, "SEND\ndestination:/queue/a\nreceipt:big\n\n"+strings.Repeat("x", 1_000_000)+"\x00")
	c.expectReceipt("big")
}

func TestReceipt(t *testing.T) {
	addr := startServer(t, Options{})

	t.Run("CONNECT", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("receipt:r-1")
		f := c.read()
		if f.Command != Receipt {
			t.Fatalf("got %s %v, want RECEIPT after CONNECTED", f.Command, f.Headers)
		}
		checkHeader(t, f, "receipt-id", "r-1")
	})

	t.Run("DISCONNECT", func(t *testing.T) {
		c := dial(t, addr)
		c.connect()
		c.write("DISCONNECT\nreceipt:bye\n\n\x00")
		f := c.read()
		if f.Command != Receipt {
			t.Fatalf("got %s %v, want RECEIPT", f.Command, f.Headers)
		}
		checkHeader(t, f, "receipt-id", "bye")
		c.expectClosed()
	})

	t.Run("a rejected frame carries it on the ERROR", func(t *testing.T) {
		c := dial(t, addr)
		c.connect()
		c.write("MESSAGE\nreceipt:r-9\n\n\x00")
		f := c.expectError("2101 Invalid frame", "A client cannot send MESSAGE.")
		checkHeader(t, f, "receipt-id", "r-9")
	})

	t.Run("no receipt header, no receipt-id", func(t *testing.T) {
		c := dial(t, addr)
		c.write("SEND\n\n\x00")
		f := c.expectError("2000 Not connected", "CONNECT must be the first frame.")
		checkNoHeader(t, f, "receipt-id")
	})
}

func TestDisconnectClosesTheConnection(t *testing.T) {
	addr := startServer(t, Options{})

	c := dial(t, addr)
	c.connect()
	c.write("DISCONNECT\n\n\x00")
	c.expectClosed()
}

func TestClientThatLeavesEndsTheSessionQuietly(t *testing.T) {
	var logged lockedBuilder
	addr := startServer(t, Options{Logger: slog.New(slog.NewTextHandler(&logged, nil))})

	c := dial(t, addr)
	c.connect()
	c.conn.Close()

	// The next connection shows that the server is still serving.
	dial(t, addr).connect()
	if s := logged.String(); s != "" {
		t.Errorf("the server logged at INFO or above:\n%s", s)
	}
}

// lockedBuilder is a strings.Builder that several goroutines can write to.
type lockedBuilder struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuilder) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuilder) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestAuthenticate(t *testing.T) {
	type credentials struct{ login, passcode string }
	var mu sync.Mutex
	var seen []credentials

	addr := startServer(t, Options{
		Authenticate: func(login, passcode string) bool {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, credentials{login, passcode})
			return login == "yun" && passcode == "secret"
		},
	})

	t.Run("right login", func(t *testing.T) {
		dial(t, addr).connect("login:yun", "passcode:secret")
	})
	t.Run("wrong passcode", func(t *testing.T) {
		c := dial(t, addr)
		c.write("CONNECT\naccept-version:1.2\nlogin:yun\npasscode:guess\n\n\x00")
		c.expectError("2004 Authentication failed", "The login or passcode is wrong.")
	})
	t.Run("no login", func(t *testing.T) {
		c := dial(t, addr)
		c.write("CONNECT\naccept-version:1.2\n\n\x00")
		c.expectError("2004 Authentication failed", "The login or passcode is wrong.")
	})
	t.Run("the version is checked first", func(t *testing.T) {
		c := dial(t, addr)
		c.write("CONNECT\naccept-version:1.1\nlogin:yun\npasscode:secret\n\n\x00")
		c.expectError("2002 Unsupported version", "Server speaks STOMP 1.2, client accepts 1.1")
	})

	mu.Lock()
	defer mu.Unlock()
	want := []credentials{{"yun", "secret"}, {"yun", "guess"}, {"", ""}}
	if len(seen) != len(want) {
		t.Fatalf("Authenticate saw %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Errorf("call %d of Authenticate saw %v, want %v", i, seen[i], want[i])
		}
	}
}

func TestFailedLoginIsLogged(t *testing.T) {
	var logged lockedBuilder
	addr := startServer(t, Options{
		Authenticate: func(_, _ string) bool { return false },
		Logger:       slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})

	for _, login := range []string{"yun", strings.Repeat("x", 1000)} {
		c := dial(t, addr)
		c.write("CONNECT\naccept-version:1.2\nlogin:" + login + "\npasscode:guess\n\n\x00")
		c.expectError("2004 Authentication failed", "The login or passcode is wrong.")
	}

	got := logged.String()
	if !strings.Contains(got, "login=yun ") {
		t.Errorf("the log does not name the login:\n%s", got)
	}
	if !strings.Contains(got, "login="+strings.Repeat("x", 64)+" ") {
		t.Errorf("a long login is not cut to 64 characters:\n%s", got)
	}
	if strings.Contains(got, "guess") {
		t.Errorf("the log has the passcode:\n%s", got)
	}
}

func TestConnectTimeout(t *testing.T) {
	const timeout = 100 * time.Millisecond
	addr := startServer(t, Options{ConnectTimeout: timeout})

	t.Run("a silent client gets an ERROR", func(t *testing.T) {
		start := time.Now()
		c := dial(t, addr)
		c.expectError("2003 CONNECT timeout", "CONNECT was not received within 100 ms.")
		if waited := time.Since(start); waited < timeout {
			t.Errorf("the ERROR came after %v, before the timeout of %v", waited, timeout)
		}
	})

	t.Run("heartbeats do not move it", func(t *testing.T) {
		c := dial(t, addr)
		start := time.Now()

		stop := make(chan struct{})
		defer close(stop)
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(timeout / 5):
					c.conn.Write([]byte("\n"))
				}
			}
		}()

		c.readError("2003 CONNECT timeout", "CONNECT was not received within 100 ms.")
		if waited := time.Since(start); waited > 10*timeout {
			t.Errorf("the ERROR came after %v; the timeout is %v", waited, timeout)
		}

		// The client is still writing when the server closes, and the server answers a
		// heartbeat it will not read with a reset. The connection ends with io.EOF or
		// with that reset, whichever the client sees first.
		if f, err := c.d.ReadFrame(); err != io.EOF && !errors.Is(err, syscall.ECONNRESET) {
			t.Fatalf("ReadFrame returned %v %v, want io.EOF or a connection reset", f, err)
		}
	})

	t.Run("half a frame does not count", func(t *testing.T) {
		c := dial(t, addr)
		c.write("CONNECT\naccept-version:1.2\n")
		c.expectError("2003 CONNECT timeout", "CONNECT was not received within 100 ms.")
	})

	t.Run("it ends with CONNECT", func(t *testing.T) {
		c := dial(t, addr)
		c.connect()
		time.Sleep(3 * timeout)
		c.write("DISCONNECT\nreceipt:still-here\n\n\x00")
		checkHeader(t, c.read(), "receipt-id", "still-here")
	})
}

func TestConnectTimeoutCanBeTurnedOff(t *testing.T) {
	// With a mistake in the option handling, a negative value would be a deadline in the
	// past and the client would get an ERROR at once.
	addr := startServer(t, Options{ConnectTimeout: -1})

	c := dial(t, addr)
	time.Sleep(200 * time.Millisecond)
	c.connect()
}

func TestServerSendsHeartbeats(t *testing.T) {
	addr := startServer(t, Options{HeartbeatSend: 20 * time.Millisecond})

	t.Run("at its own interval when the client asks for more", func(t *testing.T) {
		c := dial(t, addr)
		checkHeader(t, c.connect("heart-beat:0,1"), "heart-beat", "20,1000")
		for i := range 5 {
			if f := c.read(); f.Command != Heartbeat {
				t.Fatalf("frame %d is %s %v, want a heartbeat", i, f.Command, f.Headers)
			}
		}
	})

	t.Run("at the client's interval when that is longer", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("heart-beat:0,300")
		start := time.Now()
		if f := c.read(); f.Command != Heartbeat {
			t.Fatalf("got %s %v, want a heartbeat", f.Command, f.Headers)
		}
		if waited := time.Since(start); waited < 250*time.Millisecond {
			t.Errorf("the first heartbeat came after %v, want about 300ms", waited)
		}
	})

	for _, header := range []string{"heart-beat:0,0", "heart-beat:1000,0", ""} {
		t.Run("none for "+header, func(t *testing.T) {
			c := dial(t, addr)
			if header == "" {
				c.connect()
			} else {
				c.connect(header)
			}
			c.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
			f, err := c.d.ReadFrame()
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("ReadFrame returned %v %v, want a timeout", f, err)
			}
		})
	}
}

func TestSilentClientIsDisconnected(t *testing.T) {
	const interval = 100 * time.Millisecond
	addr := startServer(t, Options{HeartbeatReceive: interval})

	t.Run("after twice the interval, without an ERROR", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("heart-beat:1,0")
		start := time.Now()
		c.expectClosed()
		if waited := time.Since(start); waited < 2*interval-interval/5 {
			t.Errorf("the connection closed after %v, want about %v", waited, 2*interval)
		}
	})

	t.Run("the client's interval counts when it is longer", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("heart-beat:300,0")
		start := time.Now()
		c.expectClosed()
		if waited := time.Since(start); waited < 500*time.Millisecond {
			t.Errorf("the connection closed after %v, want about 600ms", waited)
		}
	})

	t.Run("heartbeats keep the connection", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("heart-beat:100,0")
		for range 24 {
			time.Sleep(interval / 4)
			c.write("\n")
		}
		c.write("DISCONNECT\nreceipt:still-here\n\n\x00")
		checkHeader(t, c.read(), "receipt-id", "still-here")
	})

	t.Run("a client that sends no heartbeats is not checked", func(t *testing.T) {
		c := dial(t, addr)
		c.connect("heart-beat:0,0")
		time.Sleep(4 * interval)
		c.write("DISCONNECT\nreceipt:still-here\n\n\x00")
		checkHeader(t, c.read(), "receipt-id", "still-here")
	})
}

func TestHeartbeatsCanBeTurnedOff(t *testing.T) {
	addr := startServer(t, Options{HeartbeatSend: -time.Second, HeartbeatReceive: -time.Second})

	// The client offers to send heartbeats every 50 ms and asks for one every 50 ms. The
	// server takes neither: it sends none, and it does not disconnect a silent client.
	c := dial(t, addr)
	checkHeader(t, c.connect("heart-beat:50,50"), "heart-beat", "0,0")

	c.conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	f, err := c.d.ReadFrame()
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("ReadFrame returned %v %v, want a timeout", f, err)
	}
}

func TestBadHeartbeatHeaderIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, value := range []string{"", "1000", "a,b", "-1,0", "0,-1", "1,2,3", "1.5,0"} {
		t.Run(value, func(t *testing.T) {
			c := dial(t, addr)
			c.write("CONNECT\naccept-version:1.2\nheart-beat:" + value + "\n\n\x00")
			c.expectError("2101 Invalid frame", "The heart-beat header must be two numbers of milliseconds.")
		})
	}
}

func TestShutdownEndsSessions(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	h := NewHandler(Options{Logger: logger, HeartbeatSend: 10 * time.Millisecond})
	srv := transport.NewServer(h, transport.Options{Logger: logger})
	go srv.Serve(ln)

	idle := dial(t, ln.Addr().String())
	connected := dial(t, ln.Addr().String())
	connected.connect("heart-beat:10,10")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	idle.expectClosed()
	for {
		f, err := connected.d.ReadFrame()
		if err == io.EOF {
			break
		}
		if err != nil || f.Command != Heartbeat {
			t.Fatalf("ReadFrame returned %v %v, want heartbeats and then io.EOF", f, err)
		}
	}
}

func TestParseHeartbeat(t *testing.T) {
	ms := time.Millisecond
	valid := []struct {
		value         string
		send, receive time.Duration
	}{
		{"0,0", 0, 0},
		{"1000,500", 1000 * ms, 500 * ms},
		{" 10 , 20 ", 10 * ms, 20 * ms},
		{"9223372036854775807,1", maxHeartbeat, ms},
	}
	for _, c := range valid {
		send, receive, err := parseHeartbeat(c.value)
		if err != nil || send != c.send || receive != c.receive {
			t.Errorf("parseHeartbeat(%q) = %v, %v, %v; want %v, %v", c.value, send, receive, err, c.send, c.receive)
		}
	}
	if 2*maxHeartbeat <= 0 {
		t.Errorf("twice maxHeartbeat overflows: %d", 2*maxHeartbeat)
	}

	for _, value := range []string{"", "10", "a,b", "-1,0", "0,-1", "1,2,3", "99999999999999999999,0"} {
		if send, receive, err := parseHeartbeat(value); err == nil {
			t.Errorf("parseHeartbeat(%q) = %v, %v; want an error", value, send, receive)
		}
	}
}

func TestHeartbeatInterval(t *testing.T) {
	s := time.Second
	cases := []struct{ sender, receiver, want time.Duration }{
		{0, 0, 0},
		{s, 0, 0},
		{0, s, 0},
		{s, s, s},
		{s, 5 * s, 5 * s},
		{5 * s, s, 5 * s},
	}
	for _, c := range cases {
		if got := heartbeatInterval(c.sender, c.receiver); got != c.want {
			t.Errorf("heartbeatInterval(%v, %v) = %v, want %v", c.sender, c.receiver, got, c.want)
		}
	}
}
