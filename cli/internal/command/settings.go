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
	"io"

	"github.com/spf13/cobra"

	"github.com/traffic-hunter/gaebolg/cli/internal/client"
	"github.com/traffic-hunter/gaebolg/cli/internal/render"
)

func settingsCommand(stdout io.Writer, g *globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "settings",
		Short: "Show the server's settings; set changes them",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return showSettings(cmd.Context(), stdout, g)
		},
	}
	cmd.AddCommand(settingsSetCommand(stdout, g))
	return cmd
}

func settingsSetCommand(stdout io.Writer, g *globals) *cobra.Command {
	var v struct {
		logLevel, connectTimeout, heartbeatSend, heartbeatReceive string
		maxFrameSize, maxSubscriptions, maxPending, resumePending int
	}
	cmd := &cobra.Command{
		Use:   "set",
		Short: "Change settings of the running server",
		Long: "Change settings of the running server: only those whose flags are given.\n\n" +
			"The log level changes at once. The limits apply to the connections and queues made\n" +
			"after the change; those that exist keep theirs. The server holds the change in\n" +
			"memory only, so a restart goes back to its settings file. The monitor takes a\n" +
			"change only when it has a token.",
		Example: "  " + name + " settings set --log-level debug\n" +
			"  " + name + " settings set --max-subscriptions 500 --connect-timeout off",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var change client.SettingsChange
			given := cmd.Flags().Changed
			if given("log-level") {
				change.LogLevel = &v.logLevel
			}
			if given("max-frame-size") {
				change.MaxFrameSize = &v.maxFrameSize
			}
			if given("connect-timeout") {
				change.ConnectTimeout = &v.connectTimeout
			}
			if given("heartbeat-send") {
				change.HeartbeatSend = &v.heartbeatSend
			}
			if given("heartbeat-receive") {
				change.HeartbeatReceive = &v.heartbeatReceive
			}
			if given("max-subscriptions") {
				change.MaxSubscriptions = &v.maxSubscriptions
			}
			if given("max-pending-bytes") {
				change.MaxPendingBytes = &v.maxPending
			}
			if given("resume-pending-bytes") {
				change.ResumePendingBytes = &v.resumePending
			}
			if change.Empty() {
				return errors.New("name at least one setting to change; see 'settings set --help'")
			}

			c, err := g.client()
			if err != nil {
				return err
			}
			s, err := c.UpdateSettings(cmd.Context(), change)
			if err != nil {
				return failed(err)
			}
			render.Settings(stdout, s, g.addr, render.Options{Color: g.color(stdout)})
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&v.logLevel, "log-level", "", "debug, info, warn or error")
	f.IntVar(&v.maxFrameSize, "max-frame-size", 0, "largest frame a client may send, in bytes")
	f.StringVar(&v.connectTimeout, "connect-timeout", "", "time a client has to send CONNECT, such as 10s, or off")
	f.StringVar(&v.heartbeatSend, "heartbeat-send", "", "shortest interval between heartbeats to a client, or off")
	f.StringVar(&v.heartbeatReceive, "heartbeat-receive", "", "interval a client is asked to send heartbeats at, or off")
	f.IntVar(&v.maxSubscriptions, "max-subscriptions", 0, "most subscriptions a client may hold")
	f.IntVar(&v.maxPending, "max-pending-bytes", 0, "most bytes a queue holds; 0 is no limit")
	f.IntVar(&v.resumePending, "resume-pending-bytes", 0, "a full queue takes messages again at or below this")
	return cmd
}

// showSettings writes the settings in effect.
func showSettings(ctx context.Context, stdout io.Writer, g *globals) error {
	c, err := g.client()
	if err != nil {
		return err
	}
	s, err := c.Settings(ctx)
	if err != nil {
		return failed(err)
	}
	render.Settings(stdout, s, g.addr, render.Options{Color: g.color(stdout)})
	return nil
}
