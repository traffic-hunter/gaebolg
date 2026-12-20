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
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
	"github.com/traffic-hunter/gaebolg/internal/stomp"
)

// client is a connected STOMP client of a test.
type client struct {
	t    *testing.T
	conn net.Conn
	d    *stomp.Decoder
}

func connected(t *testing.T, addr string) *client {
	t.Helper()

	conn := dial(t, addr)
	d, f := connect(t, conn)
	if f.Command != stomp.Connected {
		t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
	}
	return &client{t: t, conn: conn, d: d}
}

func (c *client) write(s string) {
	c.t.Helper()

	if _, err := io.WriteString(c.conn, s); err != nil {
		c.t.Fatal(err)
	}
}

// expect reads the next frame and checks its command.
func (c *client) expect(command stomp.Command) stomp.Frame {
	c.t.Helper()

	f, err := c.d.ReadFrame()
	if err != nil {
		c.t.Fatalf("ReadFrame: %v", err)
	}
	if f.Command != command {
		c.t.Fatalf("got %s %v %q, want %s", f.Command, f.Headers, f.Body, command)
	}
	return f
}

// subscribe subscribes to destination with id and waits for the receipt.
func (c *client) subscribe(id, destination string) {
	c.t.Helper()

	c.write("SUBSCRIBE\nid:" + id + "\ndestination:" + destination + "\nreceipt:sub\n\n\x00")
	c.expect(stomp.Receipt)
}

func TestMessagesReachSubscribers(t *testing.T) {
	_, addr, _ := start(t, Config{})
	a := connected(t, addr)
	a.subscribe("a", "/orders")
	b := connected(t, addr)
	b.subscribe("b", "/orders")

	pub := connected(t, addr)
	pub.write("SEND\ndestination:/orders\ncontent-type:text/plain\n\nhello\x00")

	for _, c := range []*client{a, b} {
		f := c.expect(stomp.Message)
		if string(f.Body) != "hello" {
			t.Errorf("body is %q, want hello", f.Body)
		}
		if v := header(t, f, "destination"); v != "/orders" {
			t.Errorf("destination is %q, want /orders", v)
		}
	}
}

func TestConfigReachesDispatch(t *testing.T) {
	_, addr, _ := start(t, Config{MaxSubscriptions: 1, MaxPendingBytes: 10})

	t.Run("MaxSubscriptions", func(t *testing.T) {
		c := connected(t, addr)
		c.subscribe("a", "/orders")
		c.write("SUBSCRIBE\nid:b\ndestination:/orders\n\n\x00")
		if v := header(t, c.expect(stomp.Error), "message"); v != "3001 Too many subscriptions" {
			t.Errorf("message is %q, want 3001 Too many subscriptions", v)
		}
	})

	t.Run("MaxPendingBytes", func(t *testing.T) {
		c := connected(t, addr)
		c.write("SEND\ndestination:/orders\n\n12345678901\x00")
		if v := header(t, c.expect(stomp.Error), "message"); v != "1002 Message too large" {
			t.Errorf("message is %q, want 1002 Message too large", v)
		}
	})
}

// Shutdown closes the Gateway too, so no queue goroutine outlives the server.
func TestShutdownClosesTheGateway(t *testing.T) {
	base := settledGoroutines()

	srv, addr, _ := start(t, Config{})
	c := connected(t, addr)
	for i := range 20 {
		c.subscribe(fmt.Sprint(i), fmt.Sprintf("/orders/%d", i))
	}

	shutdown(t, srv)
	if err := srv.gateway.Dispatch(dispatch.Message{Destination: "/orders/0"}); !errors.Is(err, dispatch.ErrClosed) {
		t.Errorf("Dispatch after Shutdown returned %v, want ErrClosed", err)
	}

	c.conn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base {
		t.Fatalf("%d goroutines after Shutdown, want at most %d", n, base)
	}
}

// settledGoroutines returns the goroutine count once it has stopped changing.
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
