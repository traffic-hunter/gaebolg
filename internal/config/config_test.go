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

package config

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io/fs"
	"log/slog"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg"
)

// TestMain clears the variables Parse reads, so the shell that runs the tests does not
// change what they see.
func TestMain(m *testing.M) {
	for _, name := range []string{loginEnv, passcodeEnv, monitorTokenEnv} {
		os.Unsetenv(name)
	}
	os.Exit(m.Run())
}

// writeKeyPair writes a self-signed certificate and its key as PEM files in dir.
func writeKeyPair(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	certFile = filepath.Join(dir, "tls.crt")
	keyFile = filepath.Join(dir, "tls.key")
	writeFile(t, certFile, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	writeFile(t, keyFile, string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})))
	return certFile, keyFile
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()

	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// withoutLoggerAndTLS returns cfg with the fields that cannot be compared with == cleared.
func withoutLoggerAndTLS(cfg gaebolg.Config) gaebolg.Config {
	cfg.Logger = nil
	cfg.LogLevel = nil
	cfg.TLSConfig = nil
	return cfg
}

func TestParseEveryKey(t *testing.T) {
	certFile, keyFile := writeKeyPair(t, t.TempDir())
	in := `
addr: "127.0.0.1:7000"
websocket:
  path: /stomp
tls:
  cert-file: ` + certFile + `
  key-file: ` + keyFile + `
auth:
  login: yun
  passcode: secret
stomp:
  max-frame-size: 2048
  connect-timeout: 3s
  heartbeat-send: 500ms
  heartbeat-receive: 2s
  max-subscriptions: 10
dispatch:
  max-pending-bytes: 4096
  resume-pending-bytes: 1024
  idle-queue-timeout: 5m
log:
  level: debug
  format: json
monitor:
  addr: "0.0.0.0:7000"
  token: s3cret
`
	cfg, err := Parse([]byte(in))
	if err != nil {
		t.Fatal(err)
	}

	want := gaebolg.Config{
		Addr:               "127.0.0.1:7000",
		WebSocketPath:      "/stomp",
		MaxFrameSize:       2048,
		ConnectTimeout:     3 * time.Second,
		HeartbeatSend:      500 * time.Millisecond,
		HeartbeatReceive:   2 * time.Second,
		MaxSubscriptions:   10,
		MaxPendingBytes:    4096,
		ResumePendingBytes: 1024,
		IdleQueueTimeout:   5 * time.Minute,
		MonitorAddr:        "0.0.0.0:7000",
		MonitorToken:       "s3cret",
	}
	if cfg.Authenticate == nil || !cfg.Authenticate("yun", "secret") {
		t.Error("the login and passcode of the file are refused")
	}
	cfg.Authenticate = nil // DeepEqual cannot compare functions
	if got := withoutLoggerAndTLS(cfg); !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
	if cfg.TLSConfig == nil || len(cfg.TLSConfig.Certificates) != 1 {
		t.Errorf("TLSConfig %v, want one certificate", cfg.TLSConfig)
	}
	if cfg.Logger == nil || !cfg.Logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Error("the logger does not log at debug level")
	}
	if _, ok := cfg.Logger.Handler().(*slog.JSONHandler); !ok {
		t.Errorf("the logger has a %T, want a JSON handler", cfg.Logger.Handler())
	}
}

// A file with no settings leaves every value to the server's defaults.
func TestParseEmpty(t *testing.T) {
	for _, in := range []string{"", "# nothing here\n", "---\n"} {
		cfg, err := Parse([]byte(in))
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if got := withoutLoggerAndTLS(cfg); !reflect.DeepEqual(got, gaebolg.Config{}) {
			t.Errorf("%q: got %+v, want the zero Config", in, got)
		}
		if cfg.TLSConfig != nil {
			t.Errorf("%q: TLSConfig is set", in)
		}
		ctx := context.Background()
		if cfg.Logger == nil || !cfg.Logger.Enabled(ctx, slog.LevelInfo) || cfg.Logger.Enabled(ctx, slog.LevelDebug) {
			t.Errorf("%q: the logger does not log from info level", in)
		}
		if _, ok := cfg.Logger.Handler().(*slog.TextHandler); !ok {
			t.Errorf("%q: the logger has a %T, want a text handler", in, cfg.Logger.Handler())
		}
	}
}

// A websocket block with no path, even an empty one, serves WebSocket at "/".
func TestParseWebSocketWithoutPath(t *testing.T) {
	for _, in := range []string{"websocket: {}\n", "websocket:\n", "websocket: null\n", "websocket:\n  path: \"\"\n"} {
		cfg, err := Parse([]byte(in))
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if cfg.WebSocketPath != "/" {
			t.Errorf("%q: WebSocketPath %q, want \"/\"", in, cfg.WebSocketPath)
		}
	}
}

// A monitor block with no address serves the monitor on this machine only.
func TestParseMonitorWithoutAddr(t *testing.T) {
	for _, in := range []string{"monitor: {}\n", "monitor:\n", "monitor:\n  token: s3cret\n"} {
		cfg, err := Parse([]byte(in))
		if err != nil {
			t.Fatalf("%q: %v", in, err)
		}
		if cfg.MonitorAddr != "127.0.0.1:7777" {
			t.Errorf("%q: MonitorAddr %q, want 127.0.0.1:7777", in, cfg.MonitorAddr)
		}
	}
}

func TestParseAuth(t *testing.T) {
	const file = "auth:\n  login: yun\n  passcode: secret\n"
	tests := []struct {
		name            string
		in              string
		env             map[string]string
		login, passcode string
	}{
		{"the file alone", file, nil, "yun", "secret"},
		{"a passcode of digits", "auth:\n  login: yun\n  passcode: 0123\n", nil, "yun", "0123"},
		{"the environment alone", "", map[string]string{loginEnv: "app", passcodeEnv: "k3y"}, "app", "k3y"},
		{"the environment over the file", file, map[string]string{loginEnv: "app", passcodeEnv: "k3y"}, "app", "k3y"},
		{"one from each", "auth:\n  login: yun\n", map[string]string{passcodeEnv: "k3y"}, "yun", "k3y"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}
			cfg, err := Parse([]byte(tt.in))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Authenticate == nil {
				t.Fatal("every client may connect")
			}
			if !cfg.Authenticate(tt.login, tt.passcode) {
				t.Errorf("%q with %q is refused", tt.login, tt.passcode)
			}
			for _, c := range [][2]string{
				{tt.login, "wrong"}, {"wrong", tt.passcode}, {tt.login, ""}, {"", tt.passcode}, {"", ""},
				{tt.login, tt.passcode + "x"}, {tt.passcode, tt.login},
			} {
				if cfg.Authenticate(c[0], c[1]) {
					t.Errorf("%q with %q may connect", c[0], c[1])
				}
			}
		})
	}
}

// A login that is only half there stops the server; it never leaves it open to everyone.
func TestParseAuthErrors(t *testing.T) {
	const file = "auth:\n  login: yun\n  passcode: secret\n"
	tests := []struct {
		name string
		in   string
		env  map[string]string
		want string // a part of the error message
	}{
		{"an empty block", "auth:\n", nil, "auth needs both a login and a passcode"},
		{"an empty mapping", "auth: {}\n", nil, "auth needs both a login and a passcode"},
		{"no passcode", "auth:\n  login: yun\n", nil, "auth needs both a login and a passcode"},
		{"no login", "auth:\n  passcode: secret\n", nil, "auth needs both a login and a passcode"},
		{"a null passcode", "auth:\n  login: yun\n  passcode:\n", nil, "auth needs both a login and a passcode"},
		{"an unknown key", "auth:\n  user: yun\n", nil, "line 2: field user not found"},
		{"only the login variable", "", map[string]string{loginEnv: "app"}, "auth needs both a login and a passcode"},
		{"only the passcode variable", "", map[string]string{passcodeEnv: "k3y"}, "auth needs both a login and a passcode"},
		{"empty variables", "", map[string]string{loginEnv: "", passcodeEnv: ""}, loginEnv + " is set but empty"},
		{"an empty variable over the file", file, map[string]string{passcodeEnv: ""}, passcodeEnv + " is set but empty"},
		{"a line break", file, map[string]string{passcodeEnv: "k3y\n"}, passcodeEnv + " has a line break"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}
			_, err := Parse([]byte(tt.in))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got error %v, want one that says %q", err, tt.want)
			}
			if msg := err.Error(); strings.Contains(msg, "secret") || strings.Contains(msg, "k3y") {
				t.Errorf("error %q has the passcode", msg)
			}
		})
	}
}

func TestParseMonitorTokenFromTheEnvironment(t *testing.T) {
	const file = "monitor:\n  token: s3cret\n"

	t.Run("over the file", func(t *testing.T) {
		t.Setenv(monitorTokenEnv, "from-env")
		for _, in := range []string{file, "monitor:\n"} {
			cfg, err := Parse([]byte(in))
			if err != nil {
				t.Fatalf("%q: %v", in, err)
			}
			if cfg.MonitorToken != "from-env" {
				t.Errorf("%q: MonitorToken %q, want from-env", in, cfg.MonitorToken)
			}
		}
	})
	t.Run("empty", func(t *testing.T) {
		t.Setenv(monitorTokenEnv, "")
		if _, err := Parse([]byte(file)); err == nil || !strings.Contains(err.Error(), monitorTokenEnv+" is set but empty") {
			t.Errorf("got error %v, want one that says the variable is empty", err)
		}
	})
	// gaebolg-cli reads the same variable, so a shell may have it for that.
	t.Run("without a monitor", func(t *testing.T) {
		for _, value := range []string{"from-env", ""} {
			t.Setenv(monitorTokenEnv, value)
			cfg, err := Parse(nil)
			if err != nil {
				t.Fatalf("%q: %v", value, err)
			}
			if cfg.MonitorAddr != "" || cfg.MonitorToken != "" {
				t.Errorf("%q: monitor %q with token %q, want neither", value, cfg.MonitorAddr, cfg.MonitorToken)
			}
		}
	})
}

func TestParseOff(t *testing.T) {
	in := "stomp:\n  connect-timeout: off\n  heartbeat-send: off\n  heartbeat-receive: off\ndispatch:\n  idle-queue-timeout: off\n"
	cfg, err := Parse([]byte(in))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ConnectTimeout >= 0 || cfg.HeartbeatSend >= 0 || cfg.HeartbeatReceive >= 0 || cfg.IdleQueueTimeout >= 0 {
		t.Errorf("got %v, %v, %v, %v; want every one negative, which turns it off",
			cfg.ConnectTimeout, cfg.HeartbeatSend, cfg.HeartbeatReceive, cfg.IdleQueueTimeout)
	}
}

func TestParseLogLevels(t *testing.T) {
	tests := []struct {
		level string
		want  slog.Level
	}{
		{"debug", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
		{"WARN", slog.LevelWarn},
	}
	for _, tt := range tests {
		cfg, err := Parse([]byte("log:\n  level: " + tt.level + "\n"))
		if err != nil {
			t.Fatalf("%s: %v", tt.level, err)
		}
		ctx := context.Background()
		if !cfg.Logger.Enabled(ctx, tt.want) || cfg.Logger.Enabled(ctx, tt.want-1) {
			t.Errorf("level %s: the logger does not log from %v", tt.level, tt.want)
		}
		if cfg.LogLevel == nil || cfg.LogLevel.Level() != tt.want {
			t.Errorf("level %s: LogLevel is %v, want %v", tt.level, cfg.LogLevel, tt.want)
		}
	}
}

func TestLogLevelChangesTheLogger(t *testing.T) {
	for _, format := range []string{"text", "json"} {
		cfg, err := Parse([]byte("log:\n  format: " + format + "\n"))
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		if cfg.LogLevel == nil || cfg.LogLevel.Level() != slog.LevelInfo {
			t.Fatalf("%s: LogLevel is %v, want INFO", format, cfg.LogLevel)
		}

		cfg.LogLevel.Set(slog.LevelDebug)
		if !cfg.Logger.Enabled(ctx, slog.LevelDebug) {
			t.Errorf("%s: the logger does not log debug after LogLevel moved to it", format)
		}
		cfg.LogLevel.Set(slog.LevelError)
		if cfg.Logger.Enabled(ctx, slog.LevelWarn) {
			t.Errorf("%s: the logger logs warn after LogLevel moved to error", format)
		}
	}
}

func TestParseErrors(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := writeKeyPair(t, dir)
	missing := filepath.Join(dir, "missing.pem")

	tests := []struct {
		name string
		in   string
		want string // a part of the error message
	}{
		{"an unknown key", "adr: :7000\n", `line 1: field adr not found`},
		{"an unknown nested key", "stomp:\n  max-frame: 10\n", `line 2: field max-frame not found`},
		{"a number that is not one", "stomp:\n  max-frame-size: big\n", `line 2`},
		{"a duration without a unit", "stomp:\n  connect-timeout: 10\n", `line 2: connect-timeout`},
		{"a duration that is not one", "stomp:\n  heartbeat-send: soon\n", `line 2: heartbeat-send`},
		{"a zero duration", "stomp:\n  heartbeat-receive: 0s\n", `use off`},
		{"a negative duration", "stomp:\n  connect-timeout: -1s\n", `use off`},
		{"an unknown log level", "log:\n  level: verbose\n", `line 2: log level "verbose"`},
		{"an unknown log format", "log:\n  format: xml\n", `line 2: log format "xml"`},
		{"tls without a key file", "tls:\n  cert-file: " + certFile + "\n", `tls needs both cert-file and key-file`},
		{"an empty tls block", "tls:\n", `tls needs both cert-file and key-file`},
		{"tls without a cert file", "tls:\n  key-file: " + keyFile + "\n", `tls needs both cert-file and key-file`},
		{"a missing certificate", "tls:\n  cert-file: " + missing + "\n  key-file: " + keyFile + "\n", `missing.pem`},
		{"a key that does not match", "tls:\n  cert-file: " + keyFile + "\n  key-file: " + keyFile + "\n", `tls`},
		{"two documents", "addr: :1\n---\naddr: :2\n", `one document`},
		{"not a mapping", "- addr\n", `line 1`},
		{"a section that is not a mapping", "stomp: 1\n", `line 1: cannot unmarshal !!int`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.in))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("got error %v, want one that says %q", err, tt.want)
			}
			if err != nil && strings.Contains(err.Error(), "config.") {
				t.Errorf("error %q names a Go type", err)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gaebolg.yml")
	writeFile(t, path, "addr: :7000\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":7000" {
		t.Errorf("Addr %q, want \":7000\"", cfg.Addr)
	}

	writeFile(t, path, "stomp:\n  connect-timeout: soon\n")
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), path+": line 2") {
		t.Errorf("got error %v, want one that names the file and the line", err)
	}

	if _, err := Load(filepath.Join(dir, "missing.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("got error %v, want fs.ErrNotExist", err)
	}
}

// The example file in the repository is a valid settings file that holds the defaults.
func TestExampleFile(t *testing.T) {
	cfg, err := Load(filepath.Join("..", "..", "gaebolg.example.yml"))
	if err != nil {
		t.Fatal(err)
	}
	want := gaebolg.Config{
		Addr:             ":61613",
		MaxFrameSize:     1 << 20,
		ConnectTimeout:   10 * time.Second,
		HeartbeatSend:    time.Second,
		HeartbeatReceive: time.Second,
		MaxSubscriptions: 1000,
		IdleQueueTimeout: 60 * time.Second,
	}
	if got := withoutLoggerAndTLS(cfg); !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}
