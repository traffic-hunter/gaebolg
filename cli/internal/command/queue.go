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
	"strings"

	"charm.land/huh/v2"
	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

// The changes a queue can take.
const (
	actionPause  = "pause"
	actionResume = "resume"
	actionLimit  = "limit"
	actionReset  = "reset"
	actionPurge  = "purge"
)

// queueChange is one change of the queue of destination in group. maxBytes and
// resumeBytes, for a limit, are nil when they are left as they are.
type queueChange struct {
	group, destination, action string
	maxBytes, resumeBytes      *int
}

func queueCommand(stdin io.Reader, stdout io.Writer, g *globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "queue",
		Short: "Look at the server's queues, and pause, limit, reset or purge one",
		Long: "Look at the server's queues, and pause, limit, reset or purge one.\n\n" +
			"A change gives the destination a policy of its own, which it keeps, even without\n" +
			"subscribers, until 'queue reset' puts it back on the server's settings. The server\n" +
			"holds the change in memory only, and the monitor takes it only when it has a token.",
		Args: cobra.NoArgs,
	}
	cmd.AddCommand(queueListCommand(stdout, g))
	cmd.AddCommand(queueChangeCommand(stdout, g, actionPause, "Refuse every message sent to a destination",
		"Refuse every message sent to a destination: each SEND gets an ERROR frame, 1001\n"+
			"Queue paused. The queue still delivers what it holds."))
	cmd.AddCommand(queueChangeCommand(stdout, g, actionResume, "Take messages for a paused destination again", ""))
	cmd.AddCommand(queueLimitCommand(stdout, g))
	cmd.AddCommand(queueChangeCommand(stdout, g, actionReset, "Put a destination back on the server's settings",
		"Take away the policy of a destination: it is resumed, and its queue takes the limits\n"+
			"of the server's settings."))
	cmd.AddCommand(queuePurgeCommand(stdin, stdout, g))
	return cmd
}

// queueTarget adds the --group flag that, with the one argument, names the queue to change.
func queueTarget(cmd *cobra.Command, group *string) {
	cmd.Args = cobra.ExactArgs(1)
	cmd.Flags().StringVar(group, "group", "", "group of the destination (default \"default\")")
}

// checkTarget checks the destination and the group of a change before anything is sent.
func checkTarget(group, destination string) error {
	if destination == "" {
		return errors.New("name the destination, such as /orders")
	}
	if strings.Contains(destination, "*") {
		return fmt.Errorf("%s is a pattern; a queue is changed by its own destination", destination)
	}
	if group != "" && !client.ValidGroup(group) {
		return fmt.Errorf("invalid group %q", group)
	}
	return nil
}

// queueChangeCommand returns the command of a change that takes nothing but the queue.
func queueChangeCommand(stdout io.Writer, g *globals, action, short, long string) *cobra.Command {
	var group string
	cmd := &cobra.Command{
		Use:     action + " <destination>",
		Short:   short,
		Long:    long,
		Example: "  " + name + " queue " + action + " /orders --group team-a",
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkTarget(group, args[0]); err != nil {
				return err
			}
			return changeQueue(cmd.Context(), stdout, g, queueChange{group: group, destination: args[0], action: action})
		},
	}
	queueTarget(cmd, &group)
	return cmd
}

func queueLimitCommand(stdout io.Writer, g *globals) *cobra.Command {
	var group string
	var maxBytes, resumeBytes int
	cmd := &cobra.Command{
		Use:   actionLimit + " <destination>",
		Short: "Give a destination's queue limits of its own",
		Long: "Give a destination's queue limits of its own: only those whose flags are given. The\n" +
			"queue takes them at once, so a lower limit can leave it full. A new limit without a\n" +
			"resume takes the default resume, 3/4 of the limit.",
		Example: "  " + name + " queue limit /orders --max-pending-bytes 65536\n" +
			"  " + name + " queue limit /orders --max-pending-bytes 0",
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkTarget(group, args[0]); err != nil {
				return err
			}
			change := queueChange{group: group, destination: args[0], action: actionLimit}
			if cmd.Flags().Changed("max-pending-bytes") {
				change.maxBytes = &maxBytes
			}
			if cmd.Flags().Changed("resume-pending-bytes") {
				change.resumeBytes = &resumeBytes
			}
			if change.maxBytes == nil && change.resumeBytes == nil {
				return errors.New("give --max-pending-bytes, --resume-pending-bytes or both")
			}
			return changeQueue(cmd.Context(), stdout, g, change)
		},
	}
	queueTarget(cmd, &group)
	cmd.Flags().IntVar(&maxBytes, "max-pending-bytes", 0, "most bytes the queue holds; 0 is no limit")
	cmd.Flags().IntVar(&resumeBytes, "resume-pending-bytes", 0, "a full queue takes messages again at or below this")
	return cmd
}

func queuePurgeCommand(stdin io.Reader, stdout io.Writer, g *globals) *cobra.Command {
	var group string
	var yes bool
	cmd := &cobra.Command{
		Use:   actionPurge + " <destination>",
		Short: "Drop the messages waiting in a destination's queue",
		Long: "Drop the messages waiting in a destination's queue. A message the queue is already\n" +
			"delivering is still delivered. The messages dropped cannot be brought back, so in a\n" +
			"terminal the command asks first; elsewhere it needs --yes.",
		Example: "  " + name + " queue purge /orders --yes",
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := checkTarget(group, args[0]); err != nil {
				return err
			}
			change := queueChange{group: group, destination: args[0], action: actionPurge}
			if !yes {
				if !interactive(stdin, stdout) {
					return errors.New("a purge drops messages for good; give --yes to go ahead")
				}
				ok, err := confirmPurge(cmd.Context(), stdin, stdout, change)
				if err != nil || !ok {
					return err
				}
			}
			return changeQueue(cmd.Context(), stdout, g, change)
		},
	}
	queueTarget(cmd, &group)
	cmd.Flags().BoolVar(&yes, "yes", false, "purge without asking")
	return cmd
}

// confirmPurge asks on the terminal whether to purge the queue change names.
func confirmPurge(ctx context.Context, stdin io.Reader, stdout io.Writer, change queueChange) (bool, error) {
	ok := false
	err := huh.NewForm(huh.NewGroup(purgeConfirm(change, &ok))).
		WithInput(stdin).WithOutput(stdout).WithTheme(theme).RunWithContext(ctx)
	if errors.Is(err, huh.ErrUserAborted) {
		return false, nil
	}
	return ok, err
}

func purgeConfirm(change queueChange, ok *bool) *huh.Confirm {
	return huh.NewConfirm().
		Title(fmt.Sprintf("Drop the messages waiting in %s %s?", groupName(change.group), change.destination)).
		Description("They cannot be brought back.").
		Affirmative("Purge").
		Negative("Cancel").
		Value(ok)
}

// changeQueue makes change and writes the policy it leaves, or what a purge dropped.
func changeQueue(ctx context.Context, stdout io.Writer, g *globals, change queueChange) error {
	c, err := g.client()
	if err != nil {
		return err
	}
	o := render.Options{Color: g.color(stdout)}
	var policy client.QueuePolicy
	switch change.action {
	case actionPause, actionResume:
		paused := change.action == actionPause
		policy, err = c.UpdateQueue(ctx, change.group, change.destination, client.QueueChange{Paused: &paused})
	case actionLimit:
		policy, err = c.UpdateQueue(ctx, change.group, change.destination,
			client.QueueChange{MaxPendingBytes: change.maxBytes, ResumePendingBytes: change.resumeBytes})
	case actionReset:
		policy, err = c.ResetQueue(ctx, change.group, change.destination)
	case actionPurge:
		purged, err := c.PurgeQueue(ctx, change.group, change.destination)
		if err != nil {
			return failed(err)
		}
		render.Purged(stdout, change.group, change.destination, purged, o)
		return nil
	default:
		return fmt.Errorf("no such change of a queue: %q", change.action)
	}
	if err != nil {
		return failed(err)
	}
	render.QueuePolicy(stdout, change.group, change.destination, policy, o)
	return nil
}

// groupName returns the name group is known by: an empty one is the default group.
func groupName(group string) string {
	if group == "" {
		return "default"
	}
	return group
}

func queueListCommand(stdout io.Writer, g *globals) *cobra.Command {
	var group string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List the queues, of every group or of one",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return listQueues(cmd.Context(), stdout, g, group)
		},
	}
	cmd.Flags().StringVar(&group, "group", "", "list only the queues of this group")
	return cmd
}

// listQueues writes the queue table of group, or of every group when group is empty.
func listQueues(ctx context.Context, stdout io.Writer, g *globals, group string) error {
	if group != "" && !client.ValidGroup(group) {
		return fmt.Errorf("invalid group %q", group)
	}
	c, err := g.client()
	if err != nil {
		return err
	}
	queues, err := c.Queues(ctx, group)
	if err != nil {
		return failed(err)
	}
	render.Queues(stdout, queues, render.Options{Color: g.color(stdout), Group: group})
	return nil
}
