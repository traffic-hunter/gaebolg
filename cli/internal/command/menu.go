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

	"charm.land/huh/v2"
	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

// The entries of the menu.
const (
	choiceMonitor  = "monitor"
	choiceQueues   = "queues"
	choiceSettings = "settings"
	choiceQuit     = "quit"
)

// prompt asks which menu entry to run. The menu asks through it rather than through huh,
// so tests can answer without a terminal.
type prompt interface {
	// Choose returns the entry chosen, or choiceQuit when the user left the menu.
	Choose() (string, error)
}

// interactive reports whether both ends are a terminal, so a menu can be shown and answered.
func interactive(stdin io.Reader, stdout io.Writer) bool {
	return isTerminal(stdin) && isTerminal(stdout)
}

// dashboardFlagsSet reports whether a flag of the dashboard was given, which asks for the
// dashboard rather than the menu.
func dashboardFlagsSet(cmd *cobra.Command) bool {
	for _, name := range []string{"interval", "view", "group", "once", "no-clear"} {
		if cmd.Flags().Changed(name) {
			return true
		}
	}
	return false
}

// runMenu shows the banner, then asks for an entry and runs it until the user quits. The
// monitor runs until Ctrl+C, which ends the tool; the queue list and the settings come back
// to the menu.
func runMenu(ctx context.Context, stdout, stderr io.Writer, g *globals, m *monitorOptions, p prompt) error {
	render.Banner(stdout, version(), render.Options{Color: g.color(stdout)})
	for {
		choice, err := p.Choose()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		switch choice {
		case choiceMonitor:
			return runMonitor(ctx, stdout, g, m)
		case choiceQueues:
			if err := listQueues(ctx, stdout, g, ""); err != nil {
				fmt.Fprintf(stderr, "%s: %v\n", name, err)
			}
			fmt.Fprintln(stdout)
		case choiceSettings:
			if err := showSettings(ctx, stdout, g); err != nil {
				fmt.Fprintf(stderr, "%s: %v\n", name, err)
			}
			fmt.Fprintln(stdout)
		default:
			return nil
		}
	}
}

// huhPrompt asks on the terminal.
type huhPrompt struct {
	ctx context.Context
	in  io.Reader
	out io.Writer
}

func (p huhPrompt) Choose() (string, error) {
	choice := choiceMonitor
	err := huh.NewForm(huh.NewGroup(
		huh.NewSelect[string]().
			Title("Choose what to look at").
			Description("Arrow keys to move, Enter to choose, Ctrl+C to quit.").
			Options(
				huh.NewOption("Monitor dashboard", choiceMonitor),
				huh.NewOption("Queue list", choiceQueues),
				huh.NewOption("Settings", choiceSettings),
				huh.NewOption("Quit", choiceQuit),
			).
			Value(&choice),
	)).WithInput(p.in).WithOutput(p.out).WithTheme(theme).RunWithContext(p.ctx)
	if errors.Is(err, huh.ErrUserAborted) {
		return choiceQuit, nil
	}
	return choice, err
}

// theme is the Charm theme with a dot to mark the entry under the cursor.
var theme = huh.ThemeFunc(func(isDark bool) *huh.Styles {
	s := huh.ThemeCharm(isDark)
	s.Focused.SelectSelector = s.Focused.SelectSelector.SetString("● ")
	return s
})
