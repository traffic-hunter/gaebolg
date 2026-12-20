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
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// readBufferSize is the size of the buffer that frame headers are read through. Payloads
// larger than it are read past it, so it stays small to keep an idle connection cheap.
const readBufferSize = 1 << 10

// closeWait is how long a connection gets to write its close frame and to receive the
// client's answer before the server closes it anyway. It is a variable so tests can
// shorten it.
var closeWait = 5 * time.Second

// Options configures a Handler. The zero value uses the defaults.
type Options struct {
	Path             string        // the path the server upgrades; others get 404 (default "/")
	HandshakeTimeout time.Duration // time a client has to send its upgrade request (default 10s)
	Logger           *slog.Logger  // where refused upgrades are logged (default slog.Default())
}

// Handler upgrades each connection to WebSocket and serves it with a function of the
// caller's. It is a transport.Handler.
type Handler struct {
	serve func(context.Context, *Conn) error
	opts  Options
}

var _ transport.Handler = (*Handler)(nil)

// NewHandler returns a Handler that calls serve for each upgraded connection.
func NewHandler(serve func(context.Context, *Conn) error, opts Options) *Handler {
	if opts.Path == "" {
		opts.Path = "/"
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = 10 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Handler{serve: serve, opts: opts}
}

// Serve reads the upgrade request on c and answers it. When the upgrade succeeds, it calls
// the function of the Handler, and closes the connection with a close frame once that
// returns or the server shuts down.
func (h *Handler) Serve(ctx context.Context, c *transport.Conn) error {
	if err := c.SetReadDeadline(time.Now().Add(h.opts.HandshakeTimeout)); err != nil {
		return err
	}
	limit := &headLimit{r: c, left: maxHeadSize}
	br := bufio.NewReaderSize(limit, readBufferSize)

	response, err := upgrade(br, h.opts.Path)
	if err != nil {
		var he *handshakeError
		if errors.As(err, &he) {
			h.opts.Logger.Warn("refused a WebSocket upgrade",
				"remote", c.RemoteAddr(), "status", he.status, "reason", he.text)
			if c.Send(he.response()) == nil {
				closeAfterFlush(c)
			}
		}
		return err
	}
	limit.lift()
	if err := c.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	if err := c.Send(response); err != nil {
		return err
	}

	wc := newConn(c, br)
	c.OnShutdown(wc.goAway)
	err = h.serve(ctx, wc)
	wc.CloseAfterFlush()
	wc.drain()
	closeAfterFlush(c)
	return err
}

// closeAfterFlush closes c once what is queued is written. It waits for that, because the
// server drops the queue as soon as Serve returns.
func closeAfterFlush(c *transport.Conn) {
	c.CloseAfterFlush()

	select {
	case <-c.Done():
	case <-time.After(closeWait):
	}
}
