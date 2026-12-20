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

package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
)

const (
	// name is the name of the binary, as the help and the errors show it.
	name = "gaebolg-cli"
	// tokenEnv holds the monitor token when --token is not given.
	tokenEnv = "GAEBOLG_MONITOR_TOKEN"
)

// exitError ends a command with an exit status other than 2, the status of a usage error.
type exitError struct {
	code int
	err  error
}

func (e exitError) Error() string { return e.err.Error() }
func (e exitError) Unwrap() error { return e.err }

// failed is an error of a command that was used rightly: the monitor could not be read.
func failed(err error) error { return exitError{code: 1, err: err} }

// Run runs the command line args, reading answers to the menu from stdin and writing to
// stdout and stderr, and returns the exit status. A command that watches the server stops
// when ctx is done.
func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	root := newRoot(stdin, stdout, stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return 0
	}
	var exit exitError
	if errors.As(err, &exit) {
		fmt.Fprintf(stderr, "%s: %v\n", name, exit.err)
		return exit.code
	}
	fmt.Fprintf(stderr, "%s: %v\nRun '%s --help' for usage.\n", name, err, name)
	return 2
}

// globals are the flags every command takes.
type globals struct {
	addr    string
	token   string
	timeout time.Duration
	noColor bool
}

// client returns a client for the monitor the flags name.
func (g *globals) client() (*client.Client, error) {
	if g.timeout <= 0 {
		return nil, fmt.Errorf("--timeout must be more than 0, not %v", g.timeout)
	}
	token := g.token
	if token == "" {
		token = os.Getenv(tokenEnv)
	}
	return client.New(g.addr, token, g.timeout), nil
}

// color reports whether to write in color to w: only to a terminal, and not when the
// user asked for none with --no-color or with NO_COLOR set.
func (g *globals) color(w io.Writer) bool {
	return !g.noColor && os.Getenv("NO_COLOR") == "" && isTerminal(w)
}

// isTerminal reports whether stream, a reader or a writer, is a terminal.
func isTerminal(stream any) bool {
	f, ok := stream.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func newRoot(stdin io.Reader, stdout, stderr io.Writer) *cobra.Command {
	g := &globals{}
	m := &monitorOptions{}
	root := &cobra.Command{
		Use:   name,
		Short: "Look at a running Gaebolg server, and change its settings and queues, through its monitor",
		Long: "Look at a running Gaebolg server, and change its settings and queues, through its\n" +
			"monitor.\n\n" +
			"Without a command it opens a menu in a terminal, and the monitor dashboard when\n" +
			"the output is not a terminal or a dashboard flag is given. The server must have a\n" +
			"monitor: block in its settings. When the monitor has a token, give it with --token\n" +
			"or, so that it stays out of the process list, in " + tokenEnv + ".",
		Args:          cobra.NoArgs,
		SilenceUsage:  true,
		SilenceErrors: true,
		CompletionOptions: cobra.CompletionOptions{
			DisableDefaultCmd: true,
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			if interactive(stdin, stdout) && !dashboardFlagsSet(cmd) {
				return runMenu(ctx, stdout, stderr, g, m, huhPrompt{ctx: ctx, in: stdin, out: stdout})
			}
			return runMonitor(ctx, stdout, g, m)
		},
	}
	root.SetOut(stdout)
	root.SetErr(stderr)

	f := root.PersistentFlags()
	f.StringVar(&g.addr, "addr", "127.0.0.1:7777", "address of the server's monitor, host:port or a URL")
	f.StringVar(&g.token, "token", "", "bearer token of the monitor (default $"+tokenEnv+")")
	f.DurationVar(&g.timeout, "timeout", 5*time.Second, "how long to wait for each answer")
	f.BoolVar(&g.noColor, "no-color", false, "write without color")
	m.flags(root)

	root.AddCommand(monitorCommand(stdout, g, m))
	root.AddCommand(queueCommand(stdin, stdout, g))
	root.AddCommand(settingsCommand(stdout, g))
	root.AddCommand(versionCommand(stdout))
	return root
}

func versionCommand(stdout io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the version of " + name,
		Args:  cobra.NoArgs,
		Run: func(*cobra.Command, []string) {
			fmt.Fprintln(stdout, name, version())
		},
	}
}
