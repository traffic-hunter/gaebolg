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

package gaebolg

import (
	"errors"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/monitor"
)

// modulePath is the path of this module, which names it in the build information.
const modulePath = "github.com/traffic-hunter/gaebolg"

// monitorSource reads the state of a Server for the monitor.
type monitorSource struct{ s *Server }

func (m monitorSource) Snapshot() monitor.Snapshot {
	now := time.Now()
	t := m.s.transport.Stats()
	st := m.s.handler.Stats()
	d := m.s.gateway.Stats()
	queues, _ := m.Queues("")

	errorsSent := make(map[string]uint64, len(st.ErrorsSent))
	for code, n := range st.ErrorsSent {
		errorsSent[strconv.Itoa(code)] = n
	}

	return monitor.Snapshot{
		Server: monitor.Server{
			Version:      version(),
			StartedAt:    m.s.startedAt,
			Timestamp:    now,
			UptimeMillis: now.Sub(m.s.startedAt).Milliseconds(),
		},
		Runtime: monitor.ReadRuntime(),
		Connections: monitor.Connections{
			Current:       t.Connections,
			Accepted:      t.Accepted,
			Closed:        t.Closed,
			Sessions:      st.Sessions,
			Subscriptions: st.Subscriptions,
		},
		SendQueues: monitor.SendQueues{PendingBytes: t.PendingBytes, NotWritable: t.NotWritable},
		Dispatch: monitor.Dispatch{
			Received:        d.Received,
			Patterns:        d.Patterns,
			Queued:          d.Queued,
			Dropped:         d.Dropped,
			RefusedFull:     d.RefusedFull,
			RefusedTooLarge: d.RefusedTooLarge,
			RefusedClosed:   d.RefusedClosed,
			RefusedPaused:   d.RefusedPaused,
			Purged:          d.Purged,
			Delivered:       d.Delivered,
			Skipped:         d.Skipped,
		},
		Stomp:  monitor.Stomp{ErrorsSent: errorsSent},
		Queues: queues,
	}
}

func (m monitorSource) Queues(group string) ([]monitor.Queue, error) {
	list, err := m.s.gateway.Queues(group)
	if err != nil {
		return nil, err
	}
	queues := make([]monitor.Queue, len(list))
	for i, q := range list {
		// The two types have the same fields, so one converts to the other.
		queues[i] = monitor.Queue(q)
	}
	return queues, nil
}

func (m monitorSource) UpdateQueue(group, destination string, change func(*monitor.QueuePolicy), from string) (monitor.QueuePolicy, error) {
	p, err := m.s.updateQueue(group, destination, func(p *QueuePolicy) {
		// The two types have the same fields, so one converts to the other.
		mp := monitor.QueuePolicy(*p)
		change(&mp)
		*p = QueuePolicy(mp)
	}, "remote", from)
	return monitor.QueuePolicy(p), err
}

func (m monitorSource) ResetQueue(group, destination, from string) (monitor.QueuePolicy, error) {
	p, err := m.s.resetQueue(group, destination, "remote", from)
	return monitor.QueuePolicy(p), err
}

func (m monitorSource) PurgeQueue(group, destination, from string) (monitor.Purged, error) {
	messages, bytes, err := m.s.purgeQueue(group, destination, "remote", from)
	if errors.Is(err, ErrNoQueue) {
		return monitor.Purged{}, monitor.ErrNoQueue
	}
	return monitor.Purged{Messages: messages, Bytes: bytes}, err
}

func (m monitorSource) Settings() monitor.Settings {
	return toMonitorSettings(m.s.Settings())
}

func (m monitorSource) UpdateSettings(change func(*monitor.Settings), from string) (monitor.Settings, error) {
	s, err := m.s.updateSettings(func(s *Settings) {
		ms := toMonitorSettings(*s)
		change(&ms)
		*s = fromMonitorSettings(ms)
	}, "remote", from)
	return toMonitorSettings(s), err
}

func toMonitorSettings(s Settings) monitor.Settings {
	return monitor.Settings{
		Log: monitor.LogSettings{Level: s.LogLevel},
		Stomp: monitor.StompSettings{
			MaxFrameSize:     s.MaxFrameSize,
			ConnectTimeout:   monitor.Duration(s.ConnectTimeout),
			HeartbeatSend:    monitor.Duration(s.HeartbeatSend),
			HeartbeatReceive: monitor.Duration(s.HeartbeatReceive),
			MaxSubscriptions: s.MaxSubscriptions,
		},
		Dispatch: monitor.DispatchSettings{
			MaxPendingBytes:    s.MaxPendingBytes,
			ResumePendingBytes: s.ResumePendingBytes,
		},
	}
}

func fromMonitorSettings(s monitor.Settings) Settings {
	return Settings{
		LogLevel:           s.Log.Level,
		MaxFrameSize:       s.Stomp.MaxFrameSize,
		ConnectTimeout:     time.Duration(s.Stomp.ConnectTimeout),
		HeartbeatSend:      time.Duration(s.Stomp.HeartbeatSend),
		HeartbeatReceive:   time.Duration(s.Stomp.HeartbeatReceive),
		MaxSubscriptions:   s.Stomp.MaxSubscriptions,
		MaxPendingBytes:    s.Dispatch.MaxPendingBytes,
		ResumePendingBytes: s.Dispatch.ResumePendingBytes,
	}
}

// version returns the version of this module in the running binary, or "devel" when the
// build does not say.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "devel"
	}
	v := info.Main.Version
	if info.Main.Path != modulePath {
		v = ""
		for _, dep := range info.Deps {
			if dep.Path == modulePath {
				v = dep.Version
			}
		}
	}
	if v == "" || v == "(devel)" {
		return "devel"
	}
	return v
}

var _ monitor.Source = monitorSource{}
