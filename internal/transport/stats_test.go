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

package transport_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// waitStats waits until the server's Stats pass cond.
func waitStats(t *testing.T, srv *transport.Server, what string, cond func(transport.Stats) bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		s := srv.Stats()
		if cond(s) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: stats are %+v", what, s)
		}
		time.Sleep(time.Millisecond)
	}
}

// statsHandler sends size bytes to each connection, then reads until it closes.
type statsHandler struct{ size int }

func (h statsHandler) Serve(ctx context.Context, c *transport.Conn) error {
	if h.size > 0 {
		c.Send(make([]byte, h.size))
	}
	_, err := io.Copy(io.Discard, c)
	return err
}

func startStatsServer(t *testing.T, h transport.Handler) (*transport.Server, string) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)
	t.Cleanup(func() { shutdown(t, srv) })
	return srv, ln.Addr().String()
}

func TestStatsCountConnections(t *testing.T) {
	srv, addr := startStatsServer(t, statsHandler{})

	if got := srv.Stats(); got != (transport.Stats{}) {
		t.Fatalf("before any connection: %+v, want zero", got)
	}
	conns := make([]net.Conn, 3)
	for i := range conns {
		var err error
		if conns[i], err = net.Dial("tcp", addr); err != nil {
			t.Fatal(err)
		}
		defer conns[i].Close()
	}
	waitStats(t, srv, "three connections", func(s transport.Stats) bool {
		return s.Connections == 3 && s.Accepted == 3 && s.Closed == 0
	})

	conns[0].Close()
	waitStats(t, srv, "one closed", func(s transport.Stats) bool {
		return s.Connections == 2 && s.Accepted == 3 && s.Closed == 1
	})
}

func TestStatsCountQueuedBytes(t *testing.T) {
	const size = 8 << 20 // more than a peer that does not read can take
	srv, addr := startStatsServer(t, statsHandler{size: size})

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	waitStats(t, srv, "a stuck send queue", func(s transport.Stats) bool {
		return s.Connections == 1 && s.PendingBytes > 0 && s.PendingBytes <= size && s.NotWritable == 1
	})

	go io.Copy(io.Discard, conn)
	waitStats(t, srv, "the queue drained", func(s transport.Stats) bool {
		return s.PendingBytes == 0 && s.NotWritable == 0
	})
}
