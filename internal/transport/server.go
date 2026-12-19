package transport

import (
	"context"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
)

// Options configures a Server. The zero value uses the defaults.
type Options struct {
	HighWatermark int          // TrySend refuses above this many queued bytes (default 64 KiB)
	LowWatermark  int          // ...until the queue falls to this (default 32 KiB)
	Logger        *slog.Logger // where the server logs (default slog.Default())
}

// Server accepts connections and serves each one with its Handler.
type Server struct {
	handler Handler
	opts    Options

	ctx    context.Context // passed to every handler; cancelled by Shutdown
	cancel context.CancelFunc

	mu           sync.Mutex // guards the three fields below
	ln           net.Listener
	conns        map[*Conn]struct{}
	shuttingDown bool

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
// and serves each connection in its own goroutine.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		ln.Close()
		return net.ErrClosed
	}
	s.ln = ln
	s.mu.Unlock()

	for {
		nc, err := ln.Accept()
		if err != nil {
			return err
		}
		c := newConn(nc, s.opts.HighWatermark, s.opts.LowWatermark)
		if !s.add(c) {
			// Accepted while Shutdown was closing the listener.
			c.Close()
			continue
		}
		go s.serveConn(c)
	}
}

// Shutdown stops the server. It closes the listener, cancels the context
// passed to handlers, closes every connection once its queued bytes are
// written, and waits for the handlers to return. If ctx ends first, it closes
// the remaining connections at once and returns ctx.Err().
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shuttingDown = true

	var err error
	if s.ln != nil {
		err = s.ln.Close()
		s.ln = nil
	}

	for c := range s.conns {
		c.CloseAfterFlush()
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
	// Counting under mu keeps Add from running next to Shutdown's Wait.
	s.wg.Add(1)
	return true
}

func (s *Server) remove(c *Conn) {
	s.mu.Lock()
	delete(s.conns, c)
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

	go c.writeLoop()

	s.handler.Serve(s.ctx, c)
}
