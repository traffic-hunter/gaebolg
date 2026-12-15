package transport

import "net"

// Conn is one accepted connection.
type Conn struct {
	nc net.Conn
}

func newConn(nc net.Conn) *Conn {
	return &Conn{nc: nc}
}

// Read reads from the connection. Only the goroutine running Handler.Serve calls it.
func (c *Conn) Read(p []byte) (int, error) {
	return c.nc.Read(p)
}

// Send writes b to the connection.
// For now it writes directly; a send queue replaces this in the next step.
func (c *Conn) Send(b []byte) error {
	_, err := c.nc.Write(b)
	return err
}

// RemoteAddr returns the address of the peer.
func (c *Conn) RemoteAddr() net.Addr {
	return c.nc.RemoteAddr()
}

// Close closes the connection.
func (c *Conn) Close() error {
	return c.nc.Close()
}
