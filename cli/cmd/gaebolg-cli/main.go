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

// Gaebolg-cli looks at a running Gaebolg server, and changes its settings and its queues,
// through its monitor.
//
// Usage:
//
//	gaebolg-cli [monitor] [--addr host:port] [--token t] [--view overview|queues|runtime] [--once]
//	gaebolg-cli queue list [--group g]
//	gaebolg-cli queue pause|resume|reset <destination> [--group g]
//	gaebolg-cli queue limit <destination> [--group g] [--max-pending-bytes n] [--resume-pending-bytes n]
//	gaebolg-cli queue purge <destination> [--group g] [--yes]
//	gaebolg-cli settings
//	gaebolg-cli settings set [--log-level l] [--max-subscriptions n] [--connect-timeout 10s|off] ...
//	gaebolg-cli version
//
// The token can also come from GAEBOLG_MONITOR_TOKEN. Run gaebolg-cli --help for every flag.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/traffic-hunter/gaebolg/cli/internal/command"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := command.Run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
