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
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// startHandler serves the sessions of h on a free loopback port and returns the address.
// The server is shut down when the test ends.
func startHandler(t *testing.T, h *Handler) string {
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
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return ln.Addr().String()
}

func TestLimitsAreTheOnesInEffect(t *testing.T) {
	cases := []struct {
		name string
		opts Options
		want Limits
	}{
		{
			"defaults",
			Options{},
			Limits{MaxFrameSize: 1 << 20, ConnectTimeout: 10 * time.Second, HeartbeatSend: time.Second,
				HeartbeatReceive: time.Second, MaxSubscriptions: 1000},
		},
		{
			"off",
			Options{ConnectTimeout: -time.Second, HeartbeatSend: -1, HeartbeatReceive: -time.Hour},
			Limits{MaxFrameSize: 1 << 20, ConnectTimeout: Off, HeartbeatSend: Off,
				HeartbeatReceive: Off, MaxSubscriptions: 1000},
		},
		{
			"given",
			Options{MaxFrameSize: 512, ConnectTimeout: 3 * time.Second, HeartbeatSend: 2 * time.Second,
				HeartbeatReceive: 4 * time.Second, MaxSubscriptions: 7},
			Limits{MaxFrameSize: 512, ConnectTimeout: 3 * time.Second, HeartbeatSend: 2 * time.Second,
				HeartbeatReceive: 4 * time.Second, MaxSubscriptions: 7},
		},
		{
			"heartbeats over the longest a header can carry",
			Options{HeartbeatSend: maxHeartbeat + time.Hour, HeartbeatReceive: maxHeartbeat + time.Hour},
			Limits{MaxFrameSize: 1 << 20, ConnectTimeout: 10 * time.Second, HeartbeatSend: maxHeartbeat,
				HeartbeatReceive: maxHeartbeat, MaxSubscriptions: 1000},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHandler(tc.opts)
			if got := h.Limits(); got != tc.want {
				t.Errorf("NewHandler(%+v).Limits() = %+v, want %+v", tc.opts, got, tc.want)
			}

			// SetLimits reads its argument as NewHandler reads Options.
			h = NewHandler(Options{})
			h.SetLimits(Limits{
				MaxFrameSize:     tc.opts.MaxFrameSize,
				ConnectTimeout:   tc.opts.ConnectTimeout,
				HeartbeatSend:    tc.opts.HeartbeatSend,
				HeartbeatReceive: tc.opts.HeartbeatReceive,
				MaxSubscriptions: tc.opts.MaxSubscriptions,
			})
			if got := h.Limits(); got != tc.want {
				t.Errorf("Limits() after SetLimits = %+v, want %+v", got, tc.want)
			}

			// What Limits returns, SetLimits takes back unchanged.
			h.SetLimits(h.Limits())
			if got := h.Limits(); got != tc.want {
				t.Errorf("Limits() after SetLimits(Limits()) = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestNewLimitsApplyToNewSessions(t *testing.T) {
	h := NewHandler(Options{MaxSubscriptions: 1, Logger: slog.New(slog.DiscardHandler)})
	addr := startHandler(t, h)

	before := dial(t, addr)
	checkHeader(t, before.connect(), HeaderHeartBeat, "1000,1000")

	h.SetLimits(Limits{MaxSubscriptions: 2, HeartbeatSend: 3 * time.Second, HeartbeatReceive: Off})

	after := dial(t, addr)
	checkHeader(t, after.connect(), HeaderHeartBeat, "3000,0")
	after.subscribe("id:a", "destination:/orders")
	after.subscribe("id:b", "destination:/payments")

	// The session that started before keeps the limits it started with.
	before.subscribe("id:a", "destination:/orders")
	before.write("SUBSCRIBE\nid:b\ndestination:/payments\n\n\x00")
	before.expectError("3001 Too many subscriptions", "A client can hold at most 1 subscriptions")
}

func TestNewFrameSizeAppliesToNewSessions(t *testing.T) {
	h := NewHandler(Options{MaxFrameSize: 64, Logger: slog.New(slog.DiscardHandler)})
	addr := startHandler(t, h)

	before := dial(t, addr)
	before.connect()
	h.SetLimits(Limits{MaxFrameSize: 4096})

	big := "SEND\ndestination:/orders\nreceipt:s-1\n\n" + strings.Repeat("x", 100) + "\x00"
	after := dial(t, addr)
	after.connect()
	after.write(big)
	after.expectReceipt("s-1")

	before.write(big)
	before.expectError("2100 Frame too large", "A frame can be at most 64 bytes.")
}

func TestSetLimitsWhileSessionsStart(t *testing.T) {
	h := NewHandler(Options{Logger: slog.New(slog.DiscardHandler)})
	addr := startHandler(t, h)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for n := 1; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			h.SetLimits(Limits{MaxSubscriptions: n%5 + 1, HeartbeatSend: time.Duration(n%3+1) * time.Second})
			_ = h.Limits()
		}
	})
	for range 20 {
		c := dial(t, addr)
		c.connect()
		c.subscribe("id:a", "destination:/orders")
		c.write("DISCONNECT\n\n\x00")
		c.expectClosed()
	}
	close(stop)
	wg.Wait()
}
