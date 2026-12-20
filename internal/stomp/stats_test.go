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
	"log/slog"
	"maps"
	"net"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// serveHandler serves STOMP sessions with h on a free loopback port and returns the
// address. The server is shut down when the test ends.
func serveHandler(t *testing.T, h *Handler) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := transport.NewServer(h, transport.Options{Logger: slog.New(slog.DiscardHandler)})
	go srv.Serve(ln)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(ctx)
	})
	return ln.Addr().String()
}

// waitStats waits until the Stats of h are want.
func waitStats(t *testing.T, h *Handler, want Stats) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		got := h.Stats()
		if got.Sessions == want.Sessions && got.Subscriptions == want.Subscriptions &&
			maps.Equal(got.ErrorsSent, want.ErrorsSent) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stats are %+v, want %+v", got, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStats(t *testing.T) {
	h := NewHandler(Options{Logger: slog.New(slog.DiscardHandler)})
	addr := serveHandler(t, h)
	waitStats(t, h, Stats{ErrorsSent: map[int]uint64{}})

	a := dial(t, addr)
	a.connect()
	b := dial(t, addr)
	b.connect()
	a.request("SUBSCRIBE", "id:1", "destination:/orders")
	a.request("SUBSCRIBE", "id:2", "destination:/alerts")
	b.request("SUBSCRIBE", "id:1", "destination:/orders")
	waitStats(t, h, Stats{Sessions: 2, Subscriptions: 3, ErrorsSent: map[int]uint64{}})

	a.request("UNSUBSCRIBE", "id:2")
	waitStats(t, h, Stats{Sessions: 2, Subscriptions: 2, ErrorsSent: map[int]uint64{}})

	// A client that never connected counts in the errors, not in the sessions.
	c := dial(t, addr)
	c.write("SEND\ndestination:/orders\n\n\x00")
	c.expectError("2000 Not connected", "CONNECT must be the first frame.")
	b.write("SEND\n\n\x00")
	b.read()
	waitStats(t, h, Stats{Sessions: 1, Subscriptions: 1, ErrorsSent: map[int]uint64{2000: 1, 3200: 1}})

	a.conn.Close()
	waitStats(t, h, Stats{ErrorsSent: map[int]uint64{2000: 1, 3200: 1}})
}
