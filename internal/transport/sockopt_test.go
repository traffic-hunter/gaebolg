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

//go:build unix

package transport_test

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// connHandler hands the server side of each connection to the test,
// then reads until the connection closes.
type connHandler struct {
	conns chan net.Conn
}

func (h connHandler) Serve(ctx context.Context, c *transport.Conn) error {
	h.conns <- c.NetConn()
	_, err := io.Copy(io.Discard, c)
	return err
}

// serverSide returns the TCP connection the server holds for the next client.
func serverSide(t *testing.T, h connHandler) *net.TCPConn {
	t.Helper()

	select {
	case nc := <-h.conns:
		if tc, ok := nc.(*tls.Conn); ok {
			nc = tc.NetConn()
		}
		return nc.(*net.TCPConn)
	case <-time.After(5 * time.Second):
		t.Fatal("the handler was not called")
		return nil
	}
}

// sockopt reads one integer socket option of c.
func sockopt(t *testing.T, c *net.TCPConn, level, name int) int {
	t.Helper()

	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var value int
	var optErr error
	if err := raw.Control(func(fd uintptr) {
		value, optErr = syscall.GetsockoptInt(int(fd), level, name)
	}); err != nil {
		t.Fatal(err)
	}
	if optErr != nil {
		t.Fatal(optErr)
	}
	return value
}

// checkBuffer fails the test unless got is the buffer size that was asked for.
// Linux reports twice the size that was set.
func checkBuffer(t *testing.T, name string, got, want int) {
	t.Helper()

	if got != want && got != 2*want {
		t.Fatalf("%s is %d, want %d or %d", name, got, want, 2*want)
	}
}

const bufferSize = 40 << 10

func TestSocketOptionsApplyToAcceptedConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := connHandler{conns: make(chan net.Conn, 1)}
	srv := transport.NewServer(h, transport.Options{
		WriteBuffer:     bufferSize,
		KeepAlivePeriod: -1,
	})
	go srv.Serve(ln)

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	c := serverSide(t, h)
	checkBuffer(t, "SO_SNDBUF", sockopt(t, c, syscall.SOL_SOCKET, syscall.SO_SNDBUF), bufferSize)
	if on := sockopt(t, c, syscall.SOL_SOCKET, syscall.SO_KEEPALIVE); on != 0 {
		t.Fatal("keep-alive is on, want off for a negative KeepAlivePeriod")
	}
}

func TestSocketOptionsApplyUnderTLS(t *testing.T) {
	serverConfig, clientConfig := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := connHandler{conns: make(chan net.Conn, 1)}
	srv := transport.NewServer(h, transport.Options{
		TLSConfig:       serverConfig,
		WriteBuffer:     bufferSize,
		KeepAlivePeriod: -1,
	})
	go srv.Serve(ln)

	client := dialTLS(t, ln.Addr().String(), clientConfig)
	defer client.Close()

	c := serverSide(t, h)
	checkBuffer(t, "SO_SNDBUF", sockopt(t, c, syscall.SOL_SOCKET, syscall.SO_SNDBUF), bufferSize)
	if on := sockopt(t, c, syscall.SOL_SOCKET, syscall.SO_KEEPALIVE); on != 0 {
		t.Fatal("keep-alive is on, want off for a negative KeepAlivePeriod")
	}
}

func TestSocketOptionsTurnKeepAliveOn(t *testing.T) {
	// This listener accepts connections with keep-alive off.
	lc := net.ListenConfig{KeepAlive: -1}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := connHandler{conns: make(chan net.Conn, 1)}
	srv := transport.NewServer(h, transport.Options{KeepAlivePeriod: 30 * time.Second})
	go srv.Serve(ln)

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	c := serverSide(t, h)
	if on := sockopt(t, c, syscall.SOL_SOCKET, syscall.SO_KEEPALIVE); on == 0 {
		t.Fatal("keep-alive is off, want on for a positive KeepAlivePeriod")
	}
}

func TestSocketOptionsZeroValueLeavesTheSocketAlone(t *testing.T) {
	lc := net.ListenConfig{KeepAlive: -1}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	// A connection accepted by hand shows what the listener and the OS set.
	first, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	nc, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	untouched := nc.(*net.TCPConn)

	h := connHandler{conns: make(chan net.Conn, 1)}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	c := serverSide(t, h)
	for _, opt := range []struct {
		name string
		id   int
	}{
		{"SO_SNDBUF", syscall.SO_SNDBUF},
		{"SO_KEEPALIVE", syscall.SO_KEEPALIVE},
	} {
		got := sockopt(t, c, syscall.SOL_SOCKET, opt.id)
		want := sockopt(t, untouched, syscall.SOL_SOCKET, opt.id)
		if got != want {
			t.Fatalf("%s is %d, want %d as on an untouched connection", opt.name, got, want)
		}
	}
}
