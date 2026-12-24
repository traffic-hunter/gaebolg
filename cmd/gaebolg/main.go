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
//	gaebolg [-config file] [-addr host:port] [-websocket-path /path] [-banner=false]
//	gaebolg -version
//
// -config reads the settings from a YAML file; see package internal/config for its keys.
// -addr and -websocket-path, when given, win over the file. With a WebSocket path, clients
// speak STOMP over WebSocket and upgrade at that path. -banner=false leaves out the
// banner printed at start. -version prints the version and exits.
//
// GAEBOLG_AUTH_LOGIN and GAEBOLG_AUTH_PASSCODE, when set, are the login and passcode a
// client must CONNECT with, and GAEBOLG_MONITOR_TOKEN is the token of the monitor. They win
// over the file.
//
// It serves until it gets an interrupt or a termination signal, then closes the
// connections and exits.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/traffic-hunter/gaebolg"
	"github.com/traffic-hunter/gaebolg/internal/config"
)

// errVersion is what settings returns for -version.
var errVersion = errors.New("the version was asked for")

// shutdownTimeout is how long the connections get to finish once a signal arrives.
const shutdownTimeout = 10 * time.Second

func main() {
	cfg, showBanner, err := settings(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if errors.Is(err, errVersion) {
		fmt.Println("gaebolg", version())
		return
	}
	if err != nil {
		slog.Error("could not read the settings", "err", err)
		os.Exit(2)
	}
	slog.SetDefault(cfg.Logger)
	if showBanner {
		printBanner(os.Stdout, version(), colorful(os.Stdout))
	}

	srv, err := gaebolg.New(cfg)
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

	if err := srv.ListenAndServe(); !errors.Is(err, gaebolg.ErrServerClosed) {
		slog.Error("stopped serving", "err", err)
		os.Exit(1)
	}
	if err := <-stopped; err != nil {
		slog.Error("did not shut down cleanly", "err", err)
		os.Exit(1)
	}
}

// settings reads the settings file named by -config, if any, and lays the flags that were
// given over it. It also reports whether to print the banner.
func settings(args []string) (gaebolg.Config, bool, error) {
	fs := flag.NewFlagSet("gaebolg", flag.ContinueOnError)
	path := fs.String("config", "", "read the settings from this YAML file")
	addr := fs.String("addr", ":61613", "TCP address to listen on")
	wsPath := fs.String("websocket-path", "", "serve STOMP over WebSocket at this path instead of plain TCP")
	showBanner := fs.Bool("banner", true, "print the banner at start")
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return gaebolg.Config{}, false, err
	}
	if *showVersion {
		return gaebolg.Config{}, false, errVersion
	}
	if fs.NArg() > 0 {
		return gaebolg.Config{}, false, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	var cfg gaebolg.Config
	var err error
	if *path != "" {
		cfg, err = config.Load(*path)
	} else {
		cfg, err = config.Parse(nil)
	}
	if err != nil {
		return gaebolg.Config{}, false, err
	}

	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "addr":
			cfg.Addr = *addr
		case "websocket-path":
			cfg.WebSocketPath = *wsPath
		}
	})
	return cfg, *showBanner, nil
}
