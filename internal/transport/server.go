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

package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"time"
)

// How long Serve waits before it accepts again after an error that can pass. The wait doubles
// with each error in a row.
const (
	minAcceptWait = 5 * time.Millisecond
	maxAcceptWait = time.Second
)

// Options configures a Server. The zero value uses the defaults.
type Options struct {
	HighWatermark    int           // TrySend refuses above this many queued bytes (default 64 KiB)
	LowWatermark     int           // ...until the queue falls to this (default 32 KiB)
	Logger           *slog.Logger  // where the server logs (default slog.Default())
	TLSConfig        *tls.Config   // serves TLS when set (default plain TCP)
	HandshakeTimeout time.Duration // limit for the TLS handshake (default 10s)
	LingerTimeout    time.Duration // how long CloseAfterFlush waits for the peer to close (default 2s)
	WriteBuffer      int           // socket send buffer in bytes (default: the OS default)
	KeepAlivePeriod  time.Duration // TCP keep-alive period; negative turns it off (default: as the listener set it)
}

// Server accepts connections and serves each one with its Handler.
type Server struct {
	handler Handler
	opts    Options

	ctx    context.Context // passed to every handler; cancelled by Shutdown
	cancel context.CancelFunc

	mu           sync.Mutex // guards the five fields below
	ln           net.Listener
	conns        map[*Conn]struct{}
	shuttingDown bool
	accepted     uint64
	closed       uint64

	wg sync.WaitGroup // one count per connection goroutine
}

// NewServer returns a Server that serves connections with h.
func NewServer(h Handler, opts Options) *Server {
	if opts.HighWatermark == 0 {
		opts.HighWatermark = 64 << 10
	}
	if opts.LowWatermark == 0 {
		opts.LowWatermark = 32 << 10
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.HandshakeTimeout == 0 {
		opts.HandshakeTimeout = 10 * time.Second
	}
	if opts.LingerTimeout == 0 {
		opts.LingerTimeout = 2 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		handler: h,
		opts:    opts,
		ctx:     ctx,
		cancel:  cancel,
		conns:   make(map[*Conn]struct{}),
	}
}

// Serve accepts connections on ln until ln fails or is closed,
// and serves each connection in its own goroutine. An error that can pass, such as too many
// open files, does not end it: it waits a little and accepts again.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		ln.Close()
		return net.ErrClosed
	}
	s.ln = ln
	s.mu.Unlock()

	var wait time.Duration // before the next Accept; zero unless the last one failed
	for {
		nc, err := ln.Accept()
		if temporary(err) {
			wait = min(max(2*wait, minAcceptWait), maxAcceptWait)
			s.opts.Logger.Warn("could not accept a connection; trying again", "err", err, "wait", wait)

			select {
			case <-time.After(wait):
			case <-s.ctx.Done(): // the listener is closed, so the next Accept ends the loop
			}
			continue
		}
		if err != nil {
			return err
		}
		wait = 0

		s.setSocketOption(nc)

		if s.opts.TLSConfig != nil {
			nc = tls.Server(nc, s.opts.TLSConfig)
		}
		c := newConn(nc, s.opts)
		if !s.add(c) {
			// Accepted while Shutdown was closing the listener.
			c.Close()
			continue
		}
		go s.serveConn(c)
	}
}

// temporary reports whether err, from Accept, can pass while the listener stays usable.
func temporary(err error) bool {
	var t interface{ Temporary() bool }
	return errors.As(err, &t) && t.Temporary()
}

// Shutdown stops the server. It closes the listener, cancels the context
// passed to handlers, closes every connection once its queued bytes are
// written (or calls what Conn.OnShutdown set), and waits for the handlers to
// return. If ctx ends first, it closes the remaining connections at once and
// returns ctx.Err().
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shuttingDown = true

	var err error
	if s.ln != nil {
		err = s.ln.Close()
		s.ln = nil
	}

	for c := range s.conns {
		c.shutdown()
	}
	s.mu.Unlock()

	s.cancel()

	// A WaitGroup cannot be used in a select, so a goroutine turns Wait into a channel.
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return err
	case <-ctx.Done():
		s.mu.Lock()
		for c := range s.conns {
			c.Close()
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

// add registers c and counts its goroutine. It returns false once Shutdown has started.
func (s *Server) add(c *Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.shuttingDown {
		return false
	}
	s.conns[c] = struct{}{}
	s.accepted++
	// Counting under mu keeps Add from running next to Shutdown's Wait.
	s.wg.Add(1)
	return true
}

func (s *Server) remove(c *Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.closed++
	s.mu.Unlock()

	s.wg.Done()
}

func (s *Server) serveConn(c *Conn) {
	// Deferred calls run last to first: recover, then Close, then remove.
	defer s.remove(c)
	defer c.Close()
	defer func() {
		// A panic that is not recovered ends the whole process, not just this goroutine.
		if r := recover(); r != nil {
			s.opts.Logger.Error("handler panicked; closing the connection",
				"remote", c.RemoteAddr(), "panic", r, "stack", string(debug.Stack()))
		}
	}()

	if tc, ok := c.nc.(*tls.Conn); ok {
		ctx, cancel := context.WithTimeout(s.ctx, s.opts.HandshakeTimeout)
		err := tc.HandshakeContext(ctx)
		cancel()
		if err != nil {
			s.opts.Logger.Warn("TLS handshake failed; closing the connection",
				"remote", c.RemoteAddr(), "err", err)
			return
		}
	}
	go c.writeLoop()

	if err := s.handler.Serve(s.ctx, c); err != nil {
		s.opts.Logger.Debug("handler returned an error; closing the connection",
			"remote", c.RemoteAddr(), "err", err)
	}
}

func (s *Server) setSocketOption(nc net.Conn) {
	tc, ok := nc.(*net.TCPConn)
	if !ok {
		return
	}

	// errors.Join skips the nil ones, so err stays nil when every call worked.
	var err error
	if s.opts.WriteBuffer > 0 {
		err = errors.Join(err, tc.SetWriteBuffer(s.opts.WriteBuffer))
	}
	if s.opts.KeepAlivePeriod > 0 {
		err = errors.Join(err, tc.SetKeepAlive(true), tc.SetKeepAlivePeriod(s.opts.KeepAlivePeriod))
	} else if s.opts.KeepAlivePeriod < 0 {
		err = errors.Join(err, tc.SetKeepAlive(false))
	}
	if err != nil {
		s.opts.Logger.Warn("could not set a socket option; serving the connection without it",
			"remote", nc.RemoteAddr(), "err", err)
	}
}

// Stats describes the connections of a Server at one moment.
type Stats struct {
	Connections  int    // connections being served now
	Accepted     uint64 // connections served since the server started
	Closed       uint64 // of those, the ones that have closed
	PendingBytes int    // bytes queued in send queues and not yet written
	NotWritable  int    // connections whose send queue is over the high watermark
}

// Stats returns the counts of the server. It visits every connection, so it costs more
// with more connections.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := Stats{Connections: len(s.conns), Accepted: s.accepted, Closed: s.closed}
	for c := range s.conns {
		pending, writable := c.queued()
		st.PendingBytes += pending
		if !writable {
			st.NotWritable++
		}
	}
	return st
}
