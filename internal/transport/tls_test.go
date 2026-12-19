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
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// newTLSConfigs returns a server config holding a fresh self-signed certificate
// for 127.0.0.1, and a client config that trusts it.
func newTLSConfigs(t *testing.T) (server, client *tls.Config) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "gaebolg test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	server = &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
	}
	client = &tls.Config{RootCAs: pool}
	return server, client
}

// dialTLS connects to addr and completes the TLS handshake.
func dialTLS(t *testing.T, addr string, cfg *tls.Config) *tls.Conn {
	t.Helper()

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

// echoLine writes line to conn and fails the test unless the same line comes back.
func echoLine(t *testing.T, conn net.Conn, line string) {
	t.Helper()

	if _, err := conn.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if got != line {
		t.Fatalf("got %q, want %q", got, line)
	}
}

// countingHandler echoes lines and counts the connections that reached it.
type countingHandler struct {
	served atomic.Int32
}

func (h *countingHandler) Serve(ctx context.Context, c *transport.Conn) error {
	h.served.Add(1)
	return echoHandler{}.Serve(ctx, c)
}

func TestTLSEcho(t *testing.T) {
	serverConfig, clientConfig := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srv := transport.NewServer(echoHandler{}, transport.Options{TLSConfig: serverConfig})
	go srv.Serve(ln)

	conn := dialTLS(t, ln.Addr().String(), clientConfig)
	defer conn.Close()

	echoLine(t, conn, "hello\n")
}

func TestTLSHandshakeFailureDoesNotReachHandler(t *testing.T) {
	serverConfig, _ := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := &countingHandler{}
	srv := transport.NewServer(h, transport.Options{TLSConfig: serverConfig})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Plain text is not a TLS record, so the handshake fails.
	if _, err := conn.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.Copy(io.Discard, conn); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("the server did not close a connection that failed the handshake")
	}

	shutdown(t, srv)
	if n := h.served.Load(); n != 0 {
		t.Fatalf("the handler served %d connections, want 0", n)
	}
}

func TestShutdownInterruptsTLSHandshake(t *testing.T) {
	serverConfig, clientConfig := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := &countingHandler{}
	srv := transport.NewServer(h, transport.Options{TLSConfig: serverConfig})
	go srv.Serve(ln)

	// silent connects and never starts the handshake.
	silent, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()

	// Connections are accepted in order, so once this one is served
	// the server has accepted silent as well.
	conn := dialTLS(t, ln.Addr().String(), clientConfig)
	defer conn.Close()
	echoLine(t, conn, "hello\n")

	shutdown(t, srv)
	if n := h.served.Load(); n != 1 {
		t.Fatalf("the handler served %d connections, want 1", n)
	}
}

func TestTLSHandshakeTimeoutClosesSilentConnection(t *testing.T) {
	serverConfig, _ := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := &countingHandler{}
	srv := transport.NewServer(h, transport.Options{
		TLSConfig:        serverConfig,
		HandshakeTimeout: 200 * time.Millisecond,
	})
	go srv.Serve(ln)

	// The client connects and never starts the handshake.
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.Copy(io.Discard, conn); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("the server did not close a connection that never started the handshake")
	}

	shutdown(t, srv)
	if n := h.served.Load(); n != 0 {
		t.Fatalf("the handler served %d connections, want 0", n)
	}
}

func TestTLSHandshakeTimeoutEndsWithHandshake(t *testing.T) {
	serverConfig, clientConfig := newTLSConfigs(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srv := transport.NewServer(echoHandler{}, transport.Options{
		TLSConfig:        serverConfig,
		HandshakeTimeout: 200 * time.Millisecond,
	})
	go srv.Serve(ln)

	conn := dialTLS(t, ln.Addr().String(), clientConfig)
	defer conn.Close()
	echoLine(t, conn, "before\n")

	// Well past the timeout: it must not cut a connection that finished the handshake.
	time.Sleep(500 * time.Millisecond)
	echoLine(t, conn, "after\n")
}
