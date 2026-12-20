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

// Gaebolg is a message dispatch server for STOMP over TCP or WebSocket.
//
// Usage:
//
//	gaebolg [-addr host:port] [-websocket-path /path]
//
// With -websocket-path, clients speak STOMP over WebSocket and upgrade at that path.
//
// It serves until it gets an interrupt or a termination signal, then closes the
// connections and exits.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/traffic-hunter/gaebolg"
)

// shutdownTimeout is how long the connections get to finish once a signal arrives.
const shutdownTimeout = 10 * time.Second

func main() {
	addr := flag.String("addr", ":61613", "TCP address to listen on")
	wsPath := flag.String("websocket-path", "", "serve STOMP over WebSocket at this path instead of plain TCP")
	flag.Parse()

	srv, err := gaebolg.New(gaebolg.Config{Addr: *addr, WebSocketPath: *wsPath})
	if err != nil {
		slog.Error("could not start", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		slog.Info("shutting down")

		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		stopped <- srv.Shutdown(ctx)
	}()

	slog.Info("listening", "addr", *addr, "websocket-path", *wsPath)
	if err := srv.ListenAndServe(); !errors.Is(err, gaebolg.ErrServerClosed) {
		slog.Error("stopped serving", "err", err)
		os.Exit(1)
	}
	if err := <-stopped; err != nil {
		slog.Error("did not shut down cleanly", "err", err)
		os.Exit(1)
	}
}
