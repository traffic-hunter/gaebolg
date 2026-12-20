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
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// version is the STOMP version the server speaks.
const version = "1.2"

// sessionIDLen is the length of a session id: 13 characters of base32, 65 random bits.
const sessionIDLen = 13

// closeWait is how long a session waits for its last frame to reach the socket before it
// lets the connection close anyway.
const closeWait = 5 * time.Second

// Options configures a Handler. The zero value uses the defaults.
type Options struct {
	MaxFrameSize     int                               // largest frame a client may send, in bytes (default 1 MiB)
	ConnectTimeout   time.Duration                     // time a client has to send CONNECT; negative turns the limit off (default 10s)
	HeartbeatSend    time.Duration                     // shortest interval between heartbeats to a client; negative turns them off (default 1s)
	HeartbeatReceive time.Duration                     // interval at which a client is asked to send heartbeats; negative turns them off (default 1s)
	ServerName       string                            // server header of the CONNECTED frame (default "gaebolg")
	Authenticate     func(login, passcode string) bool // reports whether a client may connect (default: every client may)
	Logger           *slog.Logger                      // where sessions log (default slog.Default())
	Gateway          *dispatch.Gateway                 // where sessions subscribe (default: a Gateway of the Handler's own)
	MaxSubscriptions int                               // most subscriptions a client may hold (default 1000)
}

// Conn is a connection a session runs on: a *transport.Conn, or a WebSocket connection
// that has the same methods.
type Conn interface {
	io.Reader
	Send(b ...[]byte) error
	TrySend(b ...[]byte) bool
	CloseAfterFlush()
	Done() <-chan struct{}
	SetReadDeadline(t time.Time) error
	RemoteAddr() net.Addr
}

var _ Conn = (*transport.Conn)(nil)

// Handler serves each connection as a STOMP session. It is the transport.Handler of the
// server.
type Handler struct {
	opts   Options
	counts counters
}

var _ transport.Handler = (*Handler)(nil)

// NewHandler returns a Handler with the given options.
func NewHandler(opts Options) *Handler {
	if opts.MaxFrameSize == 0 {
		opts.MaxFrameSize = 1 << 20
	}
	opts.ConnectTimeout = orDefault(opts.ConnectTimeout, 10*time.Second)
	opts.HeartbeatSend = min(orDefault(opts.HeartbeatSend, time.Second), maxHeartbeat)
	opts.HeartbeatReceive = min(orDefault(opts.HeartbeatReceive, time.Second), maxHeartbeat)
	if opts.ServerName == "" {
		opts.ServerName = "gaebolg"
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Gateway == nil {
		opts.Gateway = dispatch.NewGateway(dispatch.Options{})
	}
	if opts.MaxSubscriptions == 0 {
		opts.MaxSubscriptions = 1000
	}
	return &Handler{opts: opts}
}

// orDefault turns the two special values of an option into what the session works with:
// zero becomes def, and a negative value, which turns the feature off, becomes zero.
func orDefault(d, def time.Duration) time.Duration {
	switch {
	case d == 0:
		return def
	case d < 0:
		return 0
	}
	return d
}

// Serve serves c as a STOMP session, like ServeConn.
func (h *Handler) Serve(ctx context.Context, c *transport.Conn) error {
	return h.ServeConn(ctx, c)
}

// ServeConn reads frames from c and answers them until the client disconnects, an ERROR
// frame ends the session, or the connection closes.
func (h *Handler) ServeConn(_ context.Context, c Conn) error {
	s := &session{
		opts:   &h.opts,
		counts: &h.counts,
		c:      c,
		d:      NewDecoderSize(c, h.opts.MaxFrameSize),
		id:     rand.Text()[:sessionIDLen],
	}
	s.log = h.opts.Logger.With("session", s.id, "remote", c.RemoteAddr())
	defer s.ping.stop()
	defer s.unsubscribeAll()
	defer func() {
		if s.connected {
			h.counts.sessions.Add(-1)
		}
	}()

	err := s.run()
	if errors.Is(err, net.ErrClosed) {
		// The server closed the connection, as it does when it shuts down.
		return nil
	}
	return err
}
