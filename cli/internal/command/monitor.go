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
	"bytes"
	"context"
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

// clearScreen moves the cursor home and clears the terminal.
const clearScreen = "\033[H\033[2J"

type monitorOptions struct {
	interval time.Duration
	view     string
	group    string
	once     bool
	noClear  bool
}

// flags adds the dashboard flags to cmd. The root command takes them too, since it opens
// the dashboard when no command is given.
func (m *monitorOptions) flags(cmd *cobra.Command) {
	f := cmd.Flags()
	f.DurationVar(&m.interval, "interval", time.Second, "time between two snapshots")
	f.StringVar(&m.view, "view", string(render.ViewOverview), "view to show: overview, queues or runtime")
	f.StringVar(&m.group, "group", "", "show only the queues of this group")
	f.BoolVar(&m.once, "once", false, "show one snapshot and exit")
	f.BoolVar(&m.noClear, "no-clear", false, "write each snapshot below the last instead of clearing the terminal")
}

func (m *monitorOptions) check() error {
	if m.interval <= 0 {
		return fmt.Errorf("--interval must be more than 0, not %v", m.interval)
	}
	if !render.ValidView(render.View(m.view)) {
		return fmt.Errorf("unknown view %q; use overview, queues or runtime", m.view)
	}
	if m.group != "" && !client.ValidGroup(m.group) {
		return fmt.Errorf("invalid group %q", m.group)
	}
	return nil
}

func monitorCommand(stdout io.Writer, g *globals, m *monitorOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "monitor",
		Short: "Show the monitor dashboard, refreshed until Ctrl+C",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runMonitor(cmd.Context(), stdout, g, m)
		},
	}
	m.flags(cmd)
	return cmd
}

// runMonitor shows a snapshot every interval until ctx is done, or once with --once. A
// snapshot it cannot read is shown as such, and the next one is tried at the next tick.
func runMonitor(ctx context.Context, stdout io.Writer, g *globals, m *monitorOptions) error {
	if err := m.check(); err != nil {
		return err
	}
	c, err := g.client()
	if err != nil {
		return err
	}
	opts := render.Options{Color: g.color(stdout), Group: m.group}
	clearFirst := !m.noClear && isTerminal(stdout)

	var prev *client.Snapshot
	tick := time.NewTicker(m.interval)
	defer tick.Stop()
	for {
		s, err := c.Snapshot(ctx)
		if ctx.Err() != nil {
			return nil
		}

		// Each frame is written at once, so the terminal never shows half of one.
		var frame bytes.Buffer
		if clearFirst {
			frame.WriteString(clearScreen)
		}
		if err != nil {
			render.Error(&frame, g.addr, err, opts)
		} else {
			var rates *render.Rates
			if prev != nil {
				rates = render.RatesBetween(*prev, s)
			}
			render.Dashboard(&frame, s, rates, render.View(m.view), g.addr, opts)
			prev = &s
		}
		if _, werr := stdout.Write(frame.Bytes()); werr != nil {
			return failed(werr)
		}

		if m.once {
			if err != nil {
				return failed(err)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
