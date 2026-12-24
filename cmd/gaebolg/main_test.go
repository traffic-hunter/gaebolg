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

package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gaebolg.yml")
	content := "addr: :7000\nwebsocket:\n  path: /stomp\nstomp:\n  connect-timeout: 3s\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		args   []string
		addr   string
		wsPath string
	}{
		{"no file and no flags", nil, "", ""}, // the server's defaults
		{"flags alone", []string{"-addr", ":7001", "-websocket-path", "/ws"}, ":7001", "/ws"},
		{"the file alone", []string{"-config", path}, ":7000", "/stomp"},
		{"a flag over the file", []string{"-config", path, "-addr", ":7001"}, ":7001", "/stomp"},
		{"an empty flag over the file", []string{"-config", path, "-websocket-path", ""}, ":7000", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, _, err := settings(tt.args)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Addr != tt.addr || cfg.WebSocketPath != tt.wsPath {
				t.Errorf("addr %q, websocket path %q; want %q, %q", cfg.Addr, cfg.WebSocketPath, tt.addr, tt.wsPath)
			}
			if cfg.Logger == nil {
				t.Error("no logger")
			}
		})
	}

	cfg, _, err := settings([]string{"-config", path, "-addr", ":7001"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnectTimeout != 3*time.Second {
		t.Errorf("ConnectTimeout %v, want the file's 3s", cfg.ConnectTimeout)
	}
}

func TestVersionFlag(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.yml")
	for _, args := range [][]string{
		{"-version"},
		{"--version"},
		{"-config", missing, "-version"}, // the settings are not read
	} {
		if _, _, err := settings(args); !errors.Is(err, errVersion) {
			t.Errorf("%v: got %v, want errVersion", args, err)
		}
	}
}

func TestSettingsErrors(t *testing.T) {
	if _, _, err := settings([]string{"-config", filepath.Join(t.TempDir(), "missing.yml")}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing file: got %v, want fs.ErrNotExist", err)
	}
	if _, _, err := settings([]string{"-no-such-flag"}); err == nil {
		t.Error("an unknown flag: got no error")
	}
	if _, _, err := settings([]string{"extra"}); err == nil {
		t.Error("an argument that is not a flag: got no error")
	}
}
