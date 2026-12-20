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
	"strconv"

	"charm.land/huh/v2"
	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

// The entries of the menu.
const (
	choiceMonitor     = "monitor"
	choiceQueues      = "queues"
	choiceChangeQueue = "change-queue"
	choiceSettings    = "settings"
	choiceQuit        = "quit"
)

// prompt asks which menu entry to run, and how to change a queue. The menu asks through it
// rather than through huh, so tests can answer without a terminal.
type prompt interface {
	// Choose returns the entry chosen, or choiceQuit when the user left the menu.
	Choose() (string, error)
	// ChangeQueue returns the change of one of queues the user chose, with no action when
	// the user went back.
	ChangeQueue(queues []client.Queue) (queueChange, error)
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
// monitor runs until Ctrl+C, which ends the tool; the other entries come back to the menu.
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
		case choiceChangeQueue:
			if err := menuChangeQueue(ctx, stdout, g, p); err != nil {
				if ctx.Err() != nil {
					return nil
				}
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

// menuChangeQueue asks which queue to change and how, from the queues the monitor lists,
// and makes the change.
func menuChangeQueue(ctx context.Context, stdout io.Writer, g *globals, p prompt) error {
	c, err := g.client()
	if err != nil {
		return err
	}
	queues, err := c.Queues(ctx, "")
	if err != nil {
		return err
	}
	if len(queues) == 0 {
		render.Queues(stdout, nil, render.Options{Color: g.color(stdout)})
		return nil
	}
	change, err := p.ChangeQueue(queues)
	if err != nil || change.action == "" {
		return err
	}
	return changeQueue(ctx, stdout, g, change)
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
				huh.NewOption("Change a queue", choiceChangeQueue),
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

func (p huhPrompt) ChangeQueue(queues []client.Queue) (queueChange, error) {
	// Each step can go back to the menu: Ctrl+C there, or Back.
	ask := func(fields ...huh.Field) (bool, error) {
		err := huh.NewForm(huh.NewGroup(fields...)).
			WithInput(p.in).WithOutput(p.out).WithTheme(theme).RunWithContext(p.ctx)
		if errors.Is(err, huh.ErrUserAborted) {
			return false, nil
		}
		return err == nil, err
	}

	pick := -1
	options := make([]huh.Option[int], 0, len(queues)+1)
	for i, q := range queues {
		options = append(options, huh.NewOption(groupName(q.Group)+" "+q.Destination, i))
	}
	options = append(options, huh.NewOption("Back", -1))
	if ok, err := ask(huh.NewSelect[int]().Title("Choose a queue").Options(options...).Value(&pick)); !ok || pick < 0 {
		return queueChange{}, err
	}
	q := queues[pick]
	change := queueChange{group: q.Group, destination: q.Destination}

	pauseOrResume := huh.NewOption("Pause: refuse every message sent to it", actionPause)
	if q.Paused {
		pauseOrResume = huh.NewOption("Resume: take messages again", actionResume)
	}
	if ok, err := ask(huh.NewSelect[string]().
		Title("Change "+groupName(q.Group)+" "+q.Destination).
		Options(
			pauseOrResume,
			huh.NewOption("Set limits of its own", actionLimit),
			huh.NewOption("Reset: back on the server's settings", actionReset),
			huh.NewOption("Purge: drop the messages waiting", actionPurge),
			huh.NewOption("Back", ""),
		).
		Value(&change.action)); !ok || change.action == "" {
		return queueChange{}, err
	}

	switch change.action {
	case actionLimit:
		maxText, resumeText := strconv.Itoa(q.MaxPendingBytes), ""
		if ok, err := ask(
			huh.NewInput().Title("Max pending bytes").Description("0 is no limit.").
				Value(&maxText).Validate(bytesInput(false)),
			huh.NewInput().Title("Resume pending bytes").Description("Empty takes the default, 3/4 of the limit.").
				Value(&resumeText).Validate(bytesInput(true)),
		); !ok {
			return queueChange{}, err
		}
		maxBytes, _ := strconv.Atoi(maxText)
		change.maxBytes = &maxBytes
		if resumeText != "" {
			resumeBytes, _ := strconv.Atoi(resumeText)
			change.resumeBytes = &resumeBytes
		}
	case actionPurge:
		purge := false
		if ok, err := ask(purgeConfirm(change, &purge)); !ok || !purge {
			return queueChange{}, err
		}
	}
	return change, nil
}

// bytesInput checks a number of bytes typed in, which may be empty when empty is true.
func bytesInput(empty bool) func(string) error {
	return func(s string) error {
		if s == "" && empty {
			return nil
		}
		if n, err := strconv.Atoi(s); err != nil || n < 0 {
			return errors.New("a number of bytes, 0 or more")
		}
		return nil
	}
}

// theme is the Charm theme with a dot to mark the entry under the cursor.
var theme = huh.ThemeFunc(func(isDark bool) *huh.Styles {
	s := huh.ThemeCharm(isDark)
	s.Focused.SelectSelector = s.Focused.SelectSelector.SetString("● ")
	return s
})
