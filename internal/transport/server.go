package transport

import (
	"context"
	"net"
)

// Server accepts connections and serves each one with its Handler.
type Server struct {
	handler Handler
}

// NewServer returns a Server that serves connections with h.
func NewServer(h Handler) *Server {
	return &Server{handler: h}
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
	c := newConn(nc)
	defer c.Close()

	s.handler.Serve(context.Background(), c)
}
