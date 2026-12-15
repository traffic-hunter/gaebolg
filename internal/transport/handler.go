package transport

import "context"

// Handler serves one connection.
// When Serve returns, the server closes the connection.
type Handler interface {
	Serve(ctx context.Context, c *Conn) error
}
