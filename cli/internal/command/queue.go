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
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

func queueCommand(stdout io.Writer, g *globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "queue",
		Short: "Look at the server's queues",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(queueListCommand(stdout, g))
	return cmd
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
