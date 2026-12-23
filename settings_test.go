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
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// defaults are the settings of a server made from the zero Config, logging at info.
var defaults = Settings{
	LogLevel:         slog.LevelInfo,
	MaxFrameSize:     1 << 20,
	ConnectTimeout:   10 * time.Second,
	HeartbeatSend:    time.Second,
	HeartbeatReceive: time.Second,
	MaxSubscriptions: 1000,
}

// leveled returns a logger that drops what it is given, at the level of v, or at info
// when v is nil.
func leveled(v *slog.LevelVar) *slog.Logger {
	opts := &slog.HandlerOptions{}
	if v != nil {
		opts.Level = v
	}
	return slog.New(slog.NewTextHandler(io.Discard, opts))
}

func newServer(t *testing.T, cfg Config) *Server {
	t.Helper()

	if cfg.Logger == nil {
		cfg.Logger = leveled(cfg.LogLevel)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func TestSettingsAreTheOnesInEffect(t *testing.T) {
	debug := new(slog.LevelVar)
	debug.Set(slog.LevelDebug)

	cases := []struct {
		name string
		cfg  Config
		want func(*Settings)
	}{
		{"defaults", Config{}, func(*Settings) {}},
		{"given", Config{
			LogLevel:           debug,
			MaxFrameSize:       512,
			ConnectTimeout:     3 * time.Second,
			HeartbeatSend:      2 * time.Second,
			HeartbeatReceive:   4 * time.Second,
			MaxSubscriptions:   7,
			MaxPendingBytes:    100,
			ResumePendingBytes: 50,
		}, func(s *Settings) {
			*s = Settings{LogLevel: slog.LevelDebug, MaxFrameSize: 512, ConnectTimeout: 3 * time.Second,
				HeartbeatSend: 2 * time.Second, HeartbeatReceive: 4 * time.Second, MaxSubscriptions: 7,
				MaxPendingBytes: 100, ResumePendingBytes: 50}
		}},
		{"off", Config{ConnectTimeout: -time.Second, HeartbeatSend: -1, HeartbeatReceive: -time.Hour}, func(s *Settings) {
			s.ConnectTimeout, s.HeartbeatSend, s.HeartbeatReceive = -1, -1, -1
		}},
		{"resume left to its default", Config{MaxPendingBytes: 100}, func(s *Settings) {
			s.MaxPendingBytes, s.ResumePendingBytes = 100, 75
		}},
		{"a logger at warn and no LevelVar", Config{
			Logger: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn})),
		}, func(s *Settings) { s.LogLevel = slog.LevelWarn }},
		{"a logger that logs nothing", Config{Logger: quiet}, func(s *Settings) { s.LogLevel = slog.LevelError + 4 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := defaults
			tc.want(&want)
			if got := newServer(t, tc.cfg).Settings(); got != want {
				t.Errorf("Settings() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestUpdateSettings(t *testing.T) {
	level := new(slog.LevelVar)
	srv := newServer(t, Config{LogLevel: level})

	got, err := srv.UpdateSettings(func(s *Settings) {
		s.LogLevel = slog.LevelDebug
		s.MaxFrameSize = 4096
		s.ConnectTimeout = -1
		s.HeartbeatSend = 5 * time.Second
		s.MaxSubscriptions = 3
		s.MaxPendingBytes = 1000
	})
	if err != nil {
		t.Fatal(err)
	}
	want := Settings{LogLevel: slog.LevelDebug, MaxFrameSize: 4096, ConnectTimeout: -1,
		HeartbeatSend: 5 * time.Second, HeartbeatReceive: time.Second, MaxSubscriptions: 3,
		MaxPendingBytes: 1000, ResumePendingBytes: 750}
	if got != want {
		t.Errorf("UpdateSettings returned %+v, want %+v", got, want)
	}
	if got := srv.Settings(); got != want {
		t.Errorf("Settings() = %+v, want %+v", got, want)
	}
	if level.Level() != slog.LevelDebug {
		t.Errorf("the LevelVar is at %v, want DEBUG", level.Level())
	}
}

func TestUpdateSettingsReachesNewSessions(t *testing.T) {
	srv, addr, _ := start(t, Config{})
	if _, err := srv.UpdateSettings(func(s *Settings) {
		s.HeartbeatSend, s.HeartbeatReceive = 3*time.Second, -1
	}); err != nil {
		t.Fatal(err)
	}

	_, f := connect(t, dial(t, addr))
	if v := header(t, f, "heart-beat"); v != "3000,0" {
		t.Errorf("heart-beat is %q, want 3000,0", v)
	}
}

func TestUpdateSettingsRefusesBadSettings(t *testing.T) {
	bad := map[string]struct {
		change func(*Settings)
		err    string
	}{
		"negative MaxFrameSize": {func(s *Settings) { s.MaxFrameSize = -1 }, "MaxFrameSize is -1"},
		"HeartbeatSend under 1ms": {
			func(s *Settings) { s.HeartbeatSend = time.Microsecond }, "HeartbeatSend is 1µs"},
		"HeartbeatReceive under 1ms": {
			func(s *Settings) { s.HeartbeatReceive = time.Nanosecond }, "HeartbeatReceive is 1ns"},
		"negative MaxSubscriptions": {func(s *Settings) { s.MaxSubscriptions = -1 }, "MaxSubscriptions is -1"},
		"negative MaxPendingBytes":  {func(s *Settings) { s.MaxPendingBytes = -1 }, "MaxPendingBytes is -1"},
		"ResumePendingBytes at the max": {
			func(s *Settings) { s.MaxPendingBytes, s.ResumePendingBytes = 100, 100 }, "ResumePendingBytes is 100"},
		"ResumePendingBytes with no max": {
			func(s *Settings) { s.ResumePendingBytes = 50 }, "ResumePendingBytes is set, but MaxPendingBytes is not"},
		"a log level that is not one of the four": {
			func(s *Settings) { s.LogLevel = slog.LevelInfo + 1 }, "LogLevel is INFO+1"},
		"one bad setting among good ones": {
			func(s *Settings) { s.MaxFrameSize, s.MaxSubscriptions = 64, -5 }, "MaxSubscriptions is -5"},
	}
	for name, tc := range bad {
		t.Run(name, func(t *testing.T) {
			srv := newServer(t, Config{LogLevel: new(slog.LevelVar)})
			before := srv.Settings()

			got, err := srv.UpdateSettings(tc.change)
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("UpdateSettings returned the error %v, want one with %q", err, tc.err)
			}
			if got != before {
				t.Errorf("UpdateSettings returned %+v, want the settings before, %+v", got, before)
			}
			if after := srv.Settings(); after != before {
				t.Errorf("the settings changed to %+v, want %+v", after, before)
			}
		})
	}
}

func TestLogLevelIsFixedWithoutALevelVar(t *testing.T) {
	srv := newServer(t, Config{
		Logger: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})

	_, err := srv.UpdateSettings(func(s *Settings) { s.LogLevel = slog.LevelDebug })
	if !errors.Is(err, ErrLogLevelFixed) {
		t.Errorf("UpdateSettings returned %v, want ErrLogLevelFixed", err)
	}

	// The other settings can still change, with the log level left as it is.
	got, err := srv.UpdateSettings(func(s *Settings) { s.MaxSubscriptions = 5 })
	if err != nil {
		t.Fatal(err)
	}
	if got.LogLevel != slog.LevelWarn || got.MaxSubscriptions != 5 {
		t.Errorf("UpdateSettings returned %+v, want WARN and 5 subscriptions", got)
	}
}

func TestResumeFollowsANewQueueLimit(t *testing.T) {
	srv := newServer(t, Config{MaxPendingBytes: 100})

	steps := []struct {
		change           func(*Settings)
		wantMax, wantRes int
	}{
		// A ResumePendingBytes left as it was goes back to its default when the limit moves.
		{func(s *Settings) { s.MaxPendingBytes = 1000 }, 1000, 750},
		{func(s *Settings) { s.MaxPendingBytes = 40 }, 40, 30},
		{func(s *Settings) { s.MaxPendingBytes, s.ResumePendingBytes = 200, 10 }, 200, 10},
		{func(s *Settings) { s.ResumePendingBytes = 20 }, 200, 20},
		{func(s *Settings) { s.MaxPendingBytes = 0 }, 0, 0},
	}
	for i, step := range steps {
		got, err := srv.UpdateSettings(step.change)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if got.MaxPendingBytes != step.wantMax || got.ResumePendingBytes != step.wantRes {
			t.Errorf("step %d: the queue limits are %d and %d, want %d and %d",
				i, got.MaxPendingBytes, got.ResumePendingBytes, step.wantMax, step.wantRes)
		}
	}
}

func TestUpdateSettingsLogsWhatChanged(t *testing.T) {
	var logged strings.Builder
	srv := newServer(t, Config{Logger: slog.New(slog.NewTextHandler(&logged, nil))})

	if _, err := srv.UpdateSettings(func(s *Settings) { s.MaxSubscriptions = 5 }); err != nil {
		t.Fatal(err)
	}
	line := logged.String()
	if !strings.Contains(line, "level=WARN") || !strings.Contains(line, `msg="settings changed"`) ||
		!strings.Contains(line, `MaxSubscriptions="1000 -> 5"`) || strings.Contains(line, "MaxFrameSize") {
		t.Errorf("the log is\n%s\nwant a warning that names only MaxSubscriptions, 1000 -> 5", line)
	}

	// A change that changes nothing logs nothing.
	logged.Reset()
	if _, err := srv.UpdateSettings(func(*Settings) {}); err != nil {
		t.Fatal(err)
	}
	if logged.Len() != 0 {
		t.Errorf("an update with no change logged\n%s", logged.String())
	}
}

func TestUpdateSettingsFromManyGoroutines(t *testing.T) {
	srv := newServer(t, Config{LogLevel: new(slog.LevelVar)})

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if _, err := srv.UpdateSettings(func(s *Settings) { s.MaxSubscriptions++ }); err != nil {
					t.Error(err)
					return
				}
				srv.Settings()
			}
		})
	}
	wg.Wait()

	// Each update read what the one before it wrote.
	if got := srv.Settings().MaxSubscriptions; got != 1000+8*100 {
		t.Errorf("MaxSubscriptions is %d, want %d", got, 1000+8*100)
	}
}

// IdleQueueTimeout is not one of the Settings, so an update must leave it alone.
func TestUpdateSettingsKeepsTheIdleQueueTimeout(t *testing.T) {
	srv, err := New(Config{IdleQueueTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateSettings(func(s *Settings) { s.MaxPendingBytes = 100 }); err != nil {
		t.Fatal(err)
	}
	if o := srv.gateway.Options(); o.IdleTimeout != 5*time.Second || o.MaxPendingBytes != 100 {
		t.Fatalf("the gateway has %+v, want the timeout of the Config and the new limit", o)
	}
}
