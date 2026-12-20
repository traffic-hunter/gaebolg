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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
	"github.com/traffic-hunter/gaebolg/internal/stomp"
)

// ErrLogLevelFixed is returned by [Server.UpdateSettings] for a new log level when
// [Config.LogLevel] is not set.
var ErrLogLevelFixed = errors.New("gaebolg: the log level cannot change, since Config.LogLevel is not set")

// Settings are the settings of a Server that can change while it serves. The fields read
// as those of [Config] with the same names, with the defaults filled in, and a time limit
// that is turned off is -1.
type Settings struct {
	// LogLevel is the level the server logs at. Without Config.LogLevel, it is the lowest
	// of debug, info, warn and error that the logger takes, or above error when it takes
	// none of them.
	LogLevel slog.Level

	MaxFrameSize       int
	ConnectTimeout     time.Duration
	HeartbeatSend      time.Duration
	HeartbeatReceive   time.Duration
	MaxSubscriptions   int
	MaxPendingBytes    int
	ResumePendingBytes int
}

// Settings returns the settings in effect.
func (s *Server) Settings() Settings {
	s.settingsMu.Lock()
	defer s.settingsMu.Unlock()
	return s.settings()
}

func (s *Server) settings() Settings {
	l := s.handler.Limits()
	q := s.gateway.Options()
	return Settings{
		LogLevel:           s.logLevel(),
		MaxFrameSize:       l.MaxFrameSize,
		ConnectTimeout:     l.ConnectTimeout,
		HeartbeatSend:      l.HeartbeatSend,
		HeartbeatReceive:   l.HeartbeatReceive,
		MaxSubscriptions:   l.MaxSubscriptions,
		MaxPendingBytes:    q.MaxPendingBytes,
		ResumePendingBytes: q.ResumePendingBytes,
	}
}

func (s *Server) logLevel() slog.Level {
	if s.level != nil {
		return s.level.Level()
	}
	for l := slog.LevelDebug; l <= slog.LevelError; l += 4 {
		if s.log.Enabled(context.Background(), l) {
			return l
		}
	}
	return slog.LevelError + 4
}

// UpdateSettings calls change with the settings in effect and puts in effect the settings
// change leaves, which it returns with their defaults filled in. If they are not valid, it
// changes nothing and returns the settings in effect with the error. Updates run one at a
// time, so change always sees what the update before it left.
//
// A new log level applies at once. The other settings apply to the connections and queues
// made from then on: a connection keeps the limits it started with, and a queue the limits
// it was made with. A destination with a [QueuePolicy] of its own keeps it. When change moves MaxPendingBytes but leaves ResumePendingBytes as it
// was, ResumePendingBytes goes back to its default. Every update that changes something is
// logged as a warning.
func (s *Server) UpdateSettings(change func(*Settings)) (Settings, error) {
	return s.updateSettings(change)
}

// updateSettings is UpdateSettings, with attrs added to the warning that logs the change.
func (s *Server) updateSettings(change func(*Settings), attrs ...any) (Settings, error) {
	s.settingsMu.Lock()
	defer s.settingsMu.Unlock()

	old := s.settings()
	next := old
	change(&next)
	if next.MaxPendingBytes != old.MaxPendingBytes && next.ResumePendingBytes == old.ResumePendingBytes {
		next.ResumePendingBytes = 0
	}
	if next.LogLevel != old.LogLevel {
		if s.level == nil {
			return old, ErrLogLevelFixed
		}
		if err := checkLogLevel(next.LogLevel); err != nil {
			return old, err
		}
	}
	if err := next.check(); err != nil {
		return old, err
	}

	s.handler.SetLimits(stomp.Limits{
		MaxFrameSize:     next.MaxFrameSize,
		ConnectTimeout:   next.ConnectTimeout,
		HeartbeatSend:    next.HeartbeatSend,
		HeartbeatReceive: next.HeartbeatReceive,
		MaxSubscriptions: next.MaxSubscriptions,
	})
	s.gateway.SetOptions(dispatch.Options{
		MaxPendingBytes:    next.MaxPendingBytes,
		ResumePendingBytes: next.ResumePendingBytes,
	})
	now := s.settings()
	now.LogLevel = next.LogLevel
	// Logged at the level before the change, so a move to error does not hide its own line.
	logChanges(s.log, old, now, attrs)
	if s.level != nil {
		s.level.Set(next.LogLevel)
	}
	return now, nil
}

// check reports the first setting that is not valid. Package stomp and package dispatch
// would otherwise quietly turn such values into defaults.
func (st Settings) check() error {
	if st.MaxFrameSize < 0 {
		return fmt.Errorf("gaebolg: MaxFrameSize is %d; it cannot be negative", st.MaxFrameSize)
	}
	// A heart-beat header counts in milliseconds, so a shorter interval would be sent as 0,
	// which means off.
	if err := checkHeartbeat("HeartbeatSend", st.HeartbeatSend); err != nil {
		return err
	}
	if err := checkHeartbeat("HeartbeatReceive", st.HeartbeatReceive); err != nil {
		return err
	}
	if err := checkQueue(st.MaxPendingBytes, st.ResumePendingBytes); err != nil {
		return err
	}
	if st.MaxSubscriptions < 0 {
		return fmt.Errorf("gaebolg: MaxSubscriptions is %d; it cannot be negative", st.MaxSubscriptions)
	}
	return nil
}

func checkLogLevel(l slog.Level) error {
	switch l {
	case slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError:
		return nil
	}
	return fmt.Errorf("gaebolg: LogLevel is %v; it must be DEBUG, INFO, WARN or ERROR", l)
}

func checkHeartbeat(name string, d time.Duration) error {
	if d > 0 && d < time.Millisecond {
		return fmt.Errorf("gaebolg: %s is %v; it must be at least 1ms, or negative to turn it off", name, d)
	}
	return nil
}

// checkQueue checks the queue limits.
func checkQueue(maxBytes, resumeBytes int) error {
	switch {
	case maxBytes < 0:
		return fmt.Errorf("gaebolg: MaxPendingBytes is %d; it cannot be negative", maxBytes)
	case resumeBytes < 0:
		return fmt.Errorf("gaebolg: ResumePendingBytes is %d; it cannot be negative", resumeBytes)
	case resumeBytes > 0 && maxBytes == 0:
		return errors.New("gaebolg: ResumePendingBytes is set, but MaxPendingBytes is not")
	case resumeBytes > 0 && resumeBytes >= maxBytes:
		return fmt.Errorf("gaebolg: ResumePendingBytes is %d; it must be below MaxPendingBytes, %d",
			resumeBytes, maxBytes)
	}
	return nil
}

// logChanges logs the settings that differ between old and now, as one warning that
// starts with attrs.
func logChanges(log *slog.Logger, old, now Settings, attrs []any) {
	given := len(attrs)
	add := func(name string, a, b any) {
		if a != b {
			attrs = append(attrs, name, fmt.Sprintf("%v -> %v", a, b))
		}
	}
	add("LogLevel", old.LogLevel, now.LogLevel)
	add("MaxFrameSize", old.MaxFrameSize, now.MaxFrameSize)
	add("ConnectTimeout", duration(old.ConnectTimeout), duration(now.ConnectTimeout))
	add("HeartbeatSend", duration(old.HeartbeatSend), duration(now.HeartbeatSend))
	add("HeartbeatReceive", duration(old.HeartbeatReceive), duration(now.HeartbeatReceive))
	add("MaxSubscriptions", old.MaxSubscriptions, now.MaxSubscriptions)
	add("MaxPendingBytes", old.MaxPendingBytes, now.MaxPendingBytes)
	add("ResumePendingBytes", old.ResumePendingBytes, now.ResumePendingBytes)
	if len(attrs) > given {
		log.Warn("settings changed", attrs...)
	}
}

// duration writes d as a setting reads: off when it is turned off.
func duration(d time.Duration) string {
	if d < 0 {
		return "off"
	}
	return d.String()
}
