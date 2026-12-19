package transport

import "net"

// NetConn returns the connection c wraps. It exists only in test builds.
func (c *Conn) NetConn() net.Conn {
	return c.nc
}
