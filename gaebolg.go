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

// Package gaebolg is a message dispatch server for STOMP 1.2.
//
// A program that embeds the server makes one with [New], runs it with
// [Server.ListenAndServe], and stops it with [Server.Shutdown]:
//
//	srv, err := gaebolg.New(gaebolg.Config{Addr: ":61613"})
//	if err != nil {
//		log.Fatal(err)
//	}
//	log.Fatal(srv.ListenAndServe())
//
// The server accepts connections, answers CONNECT, DISCONNECT and heartbeats, and delivers
// what clients SEND to the clients that SUBSCRIBE to its destination. Each message gets a
// single delivery attempt, so ACK, NACK and transactions are answered but change nothing.
// Clients speak STOMP over TCP, or over WebSocket when [Config.WebSocketPath] is set. With
// [Config.MonitorAddr], the server also serves its state as JSON over HTTP.
// [Server.UpdateSettings] changes the log level and the limits for new connections and
// queues while the server runs, and [Server.UpdateQueue] pauses one destination or gives
// it limits of its own; the changes are held in memory only.
package gaebolg

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
	"github.com/traffic-hunter/gaebolg/internal/monitor"
	"github.com/traffic-hunter/gaebolg/internal/stomp"
	"github.com/traffic-hunter/gaebolg/internal/transport"
	"github.com/traffic-hunter/gaebolg/internal/transport/ws"
)

// ErrServerClosed is returned by [Server.ListenAndServe] after [Server.Shutdown] is called.
var ErrServerClosed = errors.New("gaebolg: server closed")

// Config holds the settings of a Server. The zero value uses the defaults.
type Config struct {
	// Addr is the TCP address to listen on, as "host:port". The default is ":61613".
	Addr string

	// TLSConfig makes the server speak TLS when it is set. It needs at least one certificate.
	TLSConfig *tls.Config

	// WebSocketPath makes the server speak STOMP over WebSocket instead of plain TCP when it
	// is set. Clients upgrade at this path, which starts with "/", and a request for any
	// other path gets 404. The server picks the subprotocol v12.stomp when a client offers
	// it. The default, "", is plain TCP.
	WebSocketPath string

	// Authenticate reports whether a client may connect with the login and passcode of its
	// CONNECT frame; a header the client left out is "". Sessions call it at the same time
	// from their own goroutines. A client it refuses gets an ERROR frame and the connection
	// is closed. The default, nil, lets every client connect.
	Authenticate func(login, passcode string) bool

	// Logger is where the server logs. The default is slog.Default().
	Logger *slog.Logger

	// LogLevel is the level of the handler of Logger, when that handler reads its level
	// from this LevelVar. With it, Server.UpdateSettings can change the level while the
	// server runs; without it, the level is fixed.
	LogLevel *slog.LevelVar

	// MaxFrameSize is the largest STOMP frame a client may send, in bytes. A larger frame
	// gets an ERROR frame and the connection is closed. The default is 1 MiB.
	MaxFrameSize int

	// ConnectTimeout is the time a client has to send CONNECT after it connects. The
	// default is 10 seconds, and a negative value turns the limit off.
	ConnectTimeout time.Duration

	// HeartbeatSend is the shortest interval at which the server sends heartbeats to a
	// client that asks for them. The default is 1 second, and a negative value turns them
	// off.
	HeartbeatSend time.Duration

	// HeartbeatReceive is the interval at which a client that can send heartbeats is asked
	// to send them. A client that stays silent for twice the agreed interval is
	// disconnected. The default is 1 second, and a negative value turns the check off.
	HeartbeatReceive time.Duration

	// MaxSubscriptions is the most subscriptions a client may hold at once. The default is
	// 1000.
	MaxSubscriptions int

	// MaxPendingBytes is the most message bytes, bodies and the headers passed on with
	// them, the queue of one destination holds while its subscribers have not yet been
	// handed them. A SEND that does not fit waits up to a second for room, and then its
	// message is dropped without a receipt. A message larger than the limit gets an ERROR
	// frame. The default, 0, is no limit.
	MaxPendingBytes int

	// ResumePendingBytes applies with MaxPendingBytes: a queue that ran full refuses every
	// SEND until it falls to this many bytes. It must be below MaxPendingBytes. The default
	// is 3/4 of MaxPendingBytes.
	ResumePendingBytes int

	// IdleQueueTimeout is how long the queue of a destination that only pattern
	// subscriptions match may stay empty before it is dropped. The next message to the
	// destination makes a new one, but a SEND to a pattern reaches only destinations that
	// have a queue. The default is 60 seconds, the least is 1 second, and a negative value
	// keeps each queue until those subscriptions end.
	IdleQueueTimeout time.Duration

	// MonitorAddr makes the server serve its state as JSON over HTTP on this address, such
	// as "127.0.0.1:7777": connections, sessions, queues and counts of what happened to
	// messages, and the settings that Server.UpdateSettings can change. The default, "",
	// serves no monitor.
	MonitorAddr string

	// MonitorToken is the bearer token every monitor request must carry. With it, the
	// monitor also changes the settings. Without one, anyone who can reach MonitorAddr can
	// read the monitor, and nobody can change the settings through it.
	MonitorToken string
}

// Server is a Gaebolg server.
type Server struct {
	addr      string
	gateway   *dispatch.Gateway
	handler   *stomp.Handler
	transport *transport.Server
	closed    atomic.Bool // set by Shutdown

	monitorAddr string
	monitor     *http.Server // nil without a MonitorAddr
	startedAt   time.Time
	log         *slog.Logger
	about       []any          // what the log says of the server once it listens
	level       *slog.LevelVar // nil when the log level is fixed

	settingsMu sync.Mutex // runs one UpdateSettings at a time
}

// New returns a server with the settings in cfg. It does not listen yet.
func New(cfg Config) (*Server, error) {
	settings := Settings{
		MaxFrameSize:       cfg.MaxFrameSize,
		ConnectTimeout:     cfg.ConnectTimeout,
		HeartbeatSend:      cfg.HeartbeatSend,
		HeartbeatReceive:   cfg.HeartbeatReceive,
		MaxSubscriptions:   cfg.MaxSubscriptions,
		MaxPendingBytes:    cfg.MaxPendingBytes,
		ResumePendingBytes: cfg.ResumePendingBytes,
	}
	if err := settings.check(); err != nil {
		return nil, err
	}
	// Every queue wakes at this interval while it has nothing to do.
	if cfg.IdleQueueTimeout > 0 && cfg.IdleQueueTimeout < time.Second {
		return nil, fmt.Errorf("gaebolg: IdleQueueTimeout is %v; it must be at least 1s, or negative to turn it off",
			cfg.IdleQueueTimeout)
	}
	if cfg.WebSocketPath != "" && !strings.HasPrefix(cfg.WebSocketPath, "/") {
		return nil, fmt.Errorf("gaebolg: WebSocketPath is %q; it must start with \"/\"", cfg.WebSocketPath)
	}
	if cfg.MonitorToken != "" && cfg.MonitorAddr == "" {
		return nil, errors.New("gaebolg: MonitorToken is set, but MonitorAddr is not")
	}
	if cfg.Addr == "" {
		cfg.Addr = ":61613"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	g := dispatch.NewGateway(dispatch.Options{
		MaxPendingBytes:    cfg.MaxPendingBytes,
		ResumePendingBytes: cfg.ResumePendingBytes,
		IdleTimeout:        cfg.IdleQueueTimeout,
	})
	h := stomp.NewHandler(stomp.Options{
		MaxFrameSize:     cfg.MaxFrameSize,
		ConnectTimeout:   cfg.ConnectTimeout,
		HeartbeatSend:    cfg.HeartbeatSend,
		HeartbeatReceive: cfg.HeartbeatReceive,
		Authenticate:     cfg.Authenticate,
		Logger:           cfg.Logger,
		Gateway:          g,
		MaxSubscriptions: cfg.MaxSubscriptions,
	})
	var handler transport.Handler = h
	if cfg.WebSocketPath != "" {
		handler = ws.NewHandler(func(ctx context.Context, c *ws.Conn) error {
			return h.ServeConn(ctx, c)
		}, ws.Options{Path: cfg.WebSocketPath, Logger: cfg.Logger})
	}
	t := transport.NewServer(handler, transport.Options{
		Logger:    cfg.Logger,
		TLSConfig: cfg.TLSConfig,
	})
	s := &Server{
		addr:        cfg.Addr,
		gateway:     g,
		handler:     h,
		transport:   t,
		monitorAddr: cfg.MonitorAddr,
		startedAt:   time.Now(),
		log:         cfg.Logger,
		about: []any{"websocket-path", cfg.WebSocketPath, "tls", cfg.TLSConfig != nil,
			"auth", cfg.Authenticate != nil},
		level: cfg.LogLevel,
	}
	if cfg.MonitorAddr != "" {
		s.monitor = &http.Server{
			Handler:           monitor.NewHandler(monitorSource{s}, cfg.MonitorToken),
			ReadHeaderTimeout: 10 * time.Second,
			ErrorLog:          slog.NewLogLogger(cfg.Logger.Handler(), slog.LevelWarn),
		}
		if cfg.MonitorToken == "" {
			cfg.Logger.Warn("the monitor has no token; anyone who can reach it can read it",
				"monitor", cfg.MonitorAddr)
		}
	}
	return s, nil
}

// ListenAndServe listens on the configured address, and on the monitor address if there is
// one, and serves until the server stops. It logs both addresses once they are open. It
// always returns an error: ErrServerClosed after Shutdown, and otherwise the error that
// stopped it.
func (s *Server) ListenAndServe() error {
	if s.closed.Load() {
		return ErrServerClosed
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	monitorAddr := ""
	if s.monitor != nil {
		mln, err := net.Listen("tcp", s.monitorAddr)
		if err != nil {
			ln.Close()
			return fmt.Errorf("gaebolg: monitor: %w", err)
		}
		monitorAddr = mln.Addr().String()
		go s.serveMonitor(mln)
	}
	s.log.Info("listening", append([]any{"addr", ln.Addr().String(), "monitor", monitorAddr}, s.about...)...)
	return s.serve(ln)
}

// serveMonitor serves the monitor on ln until Shutdown. The tests call it with a listener
// on a free port.
func (s *Server) serveMonitor(ln net.Listener) {
	if err := s.monitor.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		s.log.Error("the monitor stopped", "err", err)
	}
}

// serve serves clients that connect to ln. The tests call it with a listener on a free
// port.
func (s *Server) serve(ln net.Listener) error {
	err := s.transport.Serve(ln)
	if s.closed.Load() {
		return ErrServerClosed
	}
	return err
}

// Shutdown stops the server. It stops delivering messages and drops those still queued,
// then stops accepting connections, closes every connection once the frames queued for it
// are written, and waits for the sessions to end. The monitor stops last, so it can be
// read while the rest shuts down. If ctx ends first, it closes the remaining connections
// at once and returns the error of ctx.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closed.Store(true)
	// Delivery stops first, so no MESSAGE is queued on a connection that is closing.
	s.gateway.Close()
	err := s.transport.Shutdown(ctx)
	if s.monitor != nil {
		if merr := s.monitor.Shutdown(ctx); err == nil {
			err = merr
		}
	}
	return err
}
