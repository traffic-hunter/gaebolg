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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/stomp"
)

// quiet is a logger that drops everything, so rejected clients do not fill the test output.
var quiet = slog.New(slog.DiscardHandler)

// start runs a server with cfg on a free loopback port. It returns the server, the address
// and a channel that gets what serve returned.
func start(t *testing.T, cfg Config) (*Server, string, <-chan error) {
	t.Helper()

	if cfg.Logger == nil {
		cfg.Logger = quiet
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.serve(ln) }()

	t.Cleanup(func() { shutdown(t, srv) })
	return srv, ln.Addr().String(), served
}

func shutdown(t *testing.T, srv *Server) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

// connect sends CONNECT on conn and returns the decoder and the frame that came back.
func connect(t *testing.T, conn net.Conn) (*stomp.Decoder, stomp.Frame) {
	t.Helper()

	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, "CONNECT\naccept-version:1.2\nhost:localhost\n\n\x00"); err != nil {
		t.Fatal(err)
	}
	d := stomp.NewDecoder(conn)
	f, err := d.ReadFrame()
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	return d, f
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func header(t *testing.T, f stomp.Frame, name stomp.HeaderName) string {
	t.Helper()

	v, ok := f.Header(name)
	if !ok {
		t.Errorf("%s frame has no %s header; headers are %v", f.Command, name, f.Headers)
	}
	return v
}

func TestServerAnswersConnect(t *testing.T) {
	_, addr, _ := start(t, Config{})

	_, f := connect(t, dial(t, addr))
	if f.Command != stomp.Connected {
		t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
	}
	if v := header(t, f, "version"); v != "1.2" {
		t.Errorf("version is %q, want 1.2", v)
	}
	if v := header(t, f, "server"); v != "gaebolg" {
		t.Errorf("server is %q, want gaebolg", v)
	}
	if v := header(t, f, "heart-beat"); v != "1000,1000" {
		t.Errorf("heart-beat is %q, want 1000,1000", v)
	}
}

func TestConfigReachesTheSession(t *testing.T) {
	_, addr, _ := start(t, Config{
		MaxFrameSize:     128,
		ConnectTimeout:   100 * time.Millisecond,
		HeartbeatSend:    3 * time.Second,
		HeartbeatReceive: -1,
	})

	t.Run("heartbeats", func(t *testing.T) {
		_, f := connect(t, dial(t, addr))
		if v := header(t, f, "heart-beat"); v != "3000,0" {
			t.Errorf("heart-beat is %q, want 3000,0", v)
		}
	})

	t.Run("frame size", func(t *testing.T) {
		conn := dial(t, addr)
		d, _ := connect(t, conn)
		io.WriteString(conn, "SEND\n\n"+strings.Repeat("x", 128)+"\x00")
		f, err := d.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		if v := header(t, f, "message"); v != "2100 Frame too large" {
			t.Errorf("message is %q, want 2100 Frame too large", v)
		}
	})

	t.Run("connect timeout", func(t *testing.T) {
		conn := dial(t, addr)
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		f, err := stomp.NewDecoder(conn).ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame: %v", err)
		}
		if v := header(t, f, "message"); v != "2003 CONNECT timeout" {
			t.Errorf("message is %q, want 2003 CONNECT timeout", v)
		}
	})
}

func TestAuthenticate(t *testing.T) {
	const (
		right = "CONNECT\naccept-version:1.2\nlogin:yun\npasscode:secret\n\n\x00"
		wrong = "CONNECT\naccept-version:1.2\nlogin:yun\npasscode:guess\n\n\x00"
	)
	check := func(login, passcode string) bool { return login == "yun" && passcode == "secret" }

	t.Run("tcp", func(t *testing.T) {
		_, addr, _ := start(t, Config{Authenticate: check})
		answer := func(frame string) stomp.Frame {
			conn := dial(t, addr)
			conn.SetDeadline(time.Now().Add(5 * time.Second))
			io.WriteString(conn, frame)
			f, err := stomp.NewDecoder(conn).ReadFrame()
			if err != nil {
				t.Fatalf("ReadFrame: %v", err)
			}
			return f
		}
		if f := answer(right); f.Command != stomp.Connected {
			t.Errorf("the right passcode got %s %v, want CONNECTED", f.Command, f.Headers)
		}
		if v := header(t, answer(wrong), "message"); v != "2004 Authentication failed" {
			t.Errorf("the wrong passcode got %q, want 2004 Authentication failed", v)
		}
	})

	t.Run("websocket", func(t *testing.T) {
		_, addr, _ := start(t, Config{Authenticate: check, WebSocketPath: "/stomp"})
		c := dialWS(t, addr, "/stomp")
		c.send(right)
		c.expect(stomp.Connected)

		c = dialWS(t, addr, "/stomp")
		c.send(wrong)
		if v := header(t, c.expect(stomp.Error), "message"); v != "2004 Authentication failed" {
			t.Errorf("the wrong passcode got %q, want 2004 Authentication failed", v)
		}
	})
}

func TestServerSpeaksTLS(t *testing.T) {
	serverConfig, clientConfig := newTLSConfigs(t)
	_, addr, _ := start(t, Config{TLSConfig: serverConfig})

	conn, err := tls.Dial("tcp", addr, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, f := connect(t, conn); f.Command != stomp.Connected {
		t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
	}
}

func TestShutdown(t *testing.T) {
	srv, addr, served := start(t, Config{})

	conn := dial(t, addr)
	d, _ := connect(t, conn)

	shutdown(t, srv)

	select {
	case err := <-served:
		if err != ErrServerClosed {
			t.Errorf("serve returned %v, want ErrServerClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after Shutdown")
	}
	if f, err := d.ReadFrame(); err != io.EOF {
		t.Errorf("ReadFrame on a connection the server closed returned %v %v, want io.EOF", f, err)
	}
	if conn, err := net.Dial("tcp", addr); err == nil {
		conn.Close()
		t.Error("the server still accepts connections after Shutdown")
	}
}

func TestListenAndServe(t *testing.T) {
	// Find a free port by taking one and giving it back.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	srv, err := New(Config{Addr: addr, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()

	// The server takes a moment to listen, so dial until it answers.
	var conn net.Conn
	for range 100 {
		if conn, err = net.Dial("tcp", addr); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("could not connect to %s: %v", addr, err)
	}
	defer conn.Close()
	if _, f := connect(t, conn); f.Command != stomp.Connected {
		t.Fatalf("got %s %v %q, want CONNECTED", f.Command, f.Headers, f.Body)
	}

	shutdown(t, srv)
	if err := <-served; err != ErrServerClosed {
		t.Errorf("ListenAndServe returned %v, want ErrServerClosed", err)
	}
	if err := srv.ListenAndServe(); err != ErrServerClosed {
		t.Errorf("ListenAndServe after Shutdown returned %v, want ErrServerClosed", err)
	}
}

func TestListenAndServeReportsABadAddress(t *testing.T) {
	srv, err := New(Config{Addr: "127.0.0.1:not-a-port", Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.ListenAndServe(); err == nil || errors.Is(err, ErrServerClosed) {
		t.Errorf("ListenAndServe returned %v, want an error about the address", err)
	}
}

func TestListenAndServeLogsTheAddressesItListensOn(t *testing.T) {
	r, w := io.Pipe()
	srv, err := New(Config{
		Addr:          "127.0.0.1:0",
		WebSocketPath: "/stomp",
		MonitorAddr:   "127.0.0.1:0",
		MonitorToken:  "s3cret",
		Logger:        slog.New(slog.NewJSONHandler(w, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()

	var line struct {
		Msg           string `json:"msg"`
		Addr          string `json:"addr"`
		WebSocketPath string `json:"websocket-path"`
		TLS           bool   `json:"tls"`
		Auth          bool   `json:"auth"`
		Monitor       string `json:"monitor"`
	}
	if err := json.NewDecoder(r).Decode(&line); err != nil {
		t.Fatal(err)
	}
	go io.Copy(io.Discard, r)

	if line.Msg != "listening" || line.WebSocketPath != "/stomp" || line.TLS || line.Auth {
		t.Errorf("logged %+v", line)
	}
	// Both ports are the ones the system chose, and both answer.
	for _, addr := range []string{line.Addr, line.Monitor} {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Errorf("could not connect to the address in the log: %v", err)
			continue
		}
		conn.Close()
	}

	shutdown(t, srv)
	if err := <-served; err != ErrServerClosed {
		t.Errorf("ListenAndServe returned %v, want ErrServerClosed", err)
	}
}

func TestListenAndServeOnATakenPortDoesNotSayItListens(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	addr := taken.Addr().String()

	for name, cfg := range map[string]Config{
		"the server's port":  {Addr: addr},
		"the monitor's port": {Addr: "127.0.0.1:0", MonitorAddr: addr, MonitorToken: "s3cret"},
	} {
		t.Run(name, func(t *testing.T) {
			var logged strings.Builder
			cfg.Logger = slog.New(slog.NewTextHandler(&logged, nil))
			srv, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := srv.ListenAndServe(); err == nil || errors.Is(err, ErrServerClosed) {
				t.Errorf("ListenAndServe returned %v, want an error about the port", err)
			}
			if strings.Contains(logged.String(), "listening") {
				t.Errorf("the log says the server listens:\n%s", logged.String())
			}
		})
	}
}

func TestNewChecksConfig(t *testing.T) {
	bad := map[string]Config{
		"negative MaxFrameSize":           {MaxFrameSize: -1},
		"HeartbeatSend under 1ms":         {HeartbeatSend: 500 * time.Microsecond},
		"HeartbeatReceive under 1ms":      {HeartbeatReceive: time.Nanosecond},
		"one bad field among good ones":   {Addr: ":0", MaxFrameSize: 1024, HeartbeatSend: time.Microsecond},
		"negative MaxFrameSize with TLS":  {TLSConfig: &tls.Config{}, MaxFrameSize: -64},
		"negative MaxSubscriptions":       {MaxSubscriptions: -1},
		"negative MaxPendingBytes":        {MaxPendingBytes: -1},
		"negative ResumePendingBytes":     {MaxPendingBytes: 100, ResumePendingBytes: -1},
		"ResumePendingBytes at the max":   {MaxPendingBytes: 100, ResumePendingBytes: 100},
		"ResumePendingBytes over the max": {MaxPendingBytes: 100, ResumePendingBytes: 200},
		"ResumePendingBytes with no max":  {ResumePendingBytes: 50},
		"IdleQueueTimeout under 1s":       {IdleQueueTimeout: 999 * time.Millisecond},
		"WebSocketPath without a slash":   {WebSocketPath: "stomp"},
		"MonitorToken without an address": {MonitorToken: "s3cret"},
	}
	for name, cfg := range bad {
		if srv, err := New(cfg); err == nil {
			t.Errorf("%s: New returned %v and no error", name, srv)
		}
	}

	good := map[string]Config{
		"zero value":               {},
		"everything turned off":    {ConnectTimeout: -1, HeartbeatSend: -1, HeartbeatReceive: -1, IdleQueueTimeout: -1},
		"heartbeats at 1ms":        {HeartbeatSend: time.Millisecond, HeartbeatReceive: time.Millisecond},
		"a small frame size limit": {MaxFrameSize: 1},
		"a queue limit":            {MaxPendingBytes: 100},
		"a queue limit and resume": {MaxPendingBytes: 100, ResumePendingBytes: 99},
		"an idle queue timeout":    {IdleQueueTimeout: time.Second},
		"a subscription limit":     {MaxSubscriptions: 1},
		"WebSocket at the root":    {WebSocketPath: "/"},
		"WebSocket at a path":      {WebSocketPath: "/stomp"},
		"a monitor":                {MonitorAddr: "127.0.0.1:7777"},
		"a monitor with a token":   {MonitorAddr: "127.0.0.1:7777", MonitorToken: "s3cret"},
	}
	for name, cfg := range good {
		if _, err := New(cfg); err != nil {
			t.Errorf("%s: New returned %v", name, err)
		}
	}
}

func TestDefaultAddr(t *testing.T) {
	srv, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if srv.addr != ":61613" {
		t.Errorf("the default address is %q, want :61613", srv.addr)
	}
}

// newTLSConfigs returns a server config holding a fresh self-signed certificate for
// 127.0.0.1, and a client config that trusts it.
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
