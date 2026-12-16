package transport

import (
	"context"
	"net"
)

// Options configures a Server. The zero value uses the defaults.
type Options struct {
	HighWatermark int // TrySend refuses above this many queued bytes (default 64 KiB)
	LowWatermark  int // ...until the queue falls to this (default 32 KiB)
}

// Server accepts connections and serves each one with its Handler.
type Server struct {
	handler Handler
	opts    Options
}

// NewServer returns a Server that serves connections with h.
func NewServer(h Handler, opts Options) *Server {
	if opts.HighWatermark == 0 {
		opts.HighWatermark = 64 << 10
	}
	if opts.LowWatermark == 0 {
		opts.LowWatermark = 32 << 10
	}
	return &Server{handler: h, opts: opts}
}

// Serve accepts connections on ln until ln fails or is closed,
// and serves each connection in its own goroutine.
func (s *Server) Serve(ln net.Listener) error {
	for {
		nc, err := ln.Accept()
		if err != nil {
			return err
		}
		go s.serveConn(nc)
	}
}

func (s *Server) serveConn(nc net.Conn) {
	c := newConn(nc, s.opts.HighWatermark, s.opts.LowWatermark)
	defer c.Close()
	go c.writeLoop()

	s.handler.Serve(context.Background(), c)
}
