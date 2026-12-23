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
	"bytes"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/traffic-hunter/gaebolg"
)

// defaultMonitorAddr is where a monitor block with no address serves the monitor: on this
// machine only.
const defaultMonitorAddr = "127.0.0.1:7777"

// The environment variables that win over the keys of the file that hold secrets, so the
// file itself can stay free of them.
const (
	loginEnv        = "GAEBOLG_AUTH_LOGIN"
	passcodeEnv     = "GAEBOLG_AUTH_PASSCODE"
	monitorTokenEnv = "GAEBOLG_MONITOR_TOKEN"
)

// file is the layout of a settings file. Fields that need more than YAML's own types are
// kept as nodes, so an error can name the key and its line.
type file struct {
	Addr      string     `yaml:"addr"`
	WebSocket *websocket `yaml:"websocket"`
	TLS       *tlsFiles  `yaml:"tls"`
	Auth      *auth      `yaml:"auth"`
	Stomp     stomp      `yaml:"stomp"`
	Dispatch  dispatch   `yaml:"dispatch"`
	Log       logging    `yaml:"log"`
	Monitor   *monitor   `yaml:"monitor"`
}

type monitor struct {
	Addr  string `yaml:"addr"`
	Token string `yaml:"token"`
}

type websocket struct {
	Path string `yaml:"path"`
}

type tlsFiles struct {
	CertFile string `yaml:"cert-file"`
	KeyFile  string `yaml:"key-file"`
}

type auth struct {
	Login    string `yaml:"login"`
	Passcode string `yaml:"passcode"`
}

type stomp struct {
	MaxFrameSize     int       `yaml:"max-frame-size"`
	ConnectTimeout   yaml.Node `yaml:"connect-timeout"`
	HeartbeatSend    yaml.Node `yaml:"heartbeat-send"`
	HeartbeatReceive yaml.Node `yaml:"heartbeat-receive"`
	MaxSubscriptions int       `yaml:"max-subscriptions"`
}

type dispatch struct {
	MaxPendingBytes    int       `yaml:"max-pending-bytes"`
	ResumePendingBytes int       `yaml:"resume-pending-bytes"`
	IdleQueueTimeout   yaml.Node `yaml:"idle-queue-timeout"`
}

type logging struct {
	Level  yaml.Node `yaml:"level"`
	Format yaml.Node `yaml:"format"`
}

// Load reads the settings file at path. See [Parse].
func Load(path string) (gaebolg.Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return gaebolg.Config{}, fmt.Errorf("config: %w", err)
	}
	cfg, err := parse(data)
	if err != nil {
		return gaebolg.Config{}, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// Parse reads the settings in data, and the login, passcode and monitor token that the
// environment has. A key it does not know is an error, and a key that is not there keeps
// the server's default. The logger it returns writes to standard error.
// Values are checked only for their form here; gaebolg.New checks the rest.
func Parse(data []byte) (gaebolg.Config, error) {
	cfg, err := parse(data)
	if err != nil {
		return gaebolg.Config{}, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

func parse(data []byte) (gaebolg.Config, error) {
	var f file
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return gaebolg.Config{}, flatten(err)
	}
	if err := dec.Decode(new(yaml.Node)); !errors.Is(err, io.EOF) {
		return gaebolg.Config{}, errors.New("a settings file holds one document")
	}

	// A block with nothing under it, such as "websocket:", decodes as null and leaves its
	// pointer nil. It is still there, so it counts as an empty block.
	var present struct {
		WebSocket yaml.Node `yaml:"websocket"`
		TLS       yaml.Node `yaml:"tls"`
		Auth      yaml.Node `yaml:"auth"`
		Monitor   yaml.Node `yaml:"monitor"`
	}
	if err := yaml.Unmarshal(data, &present); err != nil {
		return gaebolg.Config{}, flatten(err)
	}
	if f.WebSocket == nil && present.WebSocket.Kind != 0 {
		f.WebSocket = &websocket{}
	}
	if f.TLS == nil && present.TLS.Kind != 0 {
		f.TLS = &tlsFiles{}
	}
	if f.Auth == nil && present.Auth.Kind != 0 {
		f.Auth = &auth{}
	}
	if f.Monitor == nil && present.Monitor.Kind != 0 {
		f.Monitor = &monitor{}
	}

	cfg := gaebolg.Config{
		Addr:               f.Addr,
		MaxFrameSize:       f.Stomp.MaxFrameSize,
		MaxSubscriptions:   f.Stomp.MaxSubscriptions,
		MaxPendingBytes:    f.Dispatch.MaxPendingBytes,
		ResumePendingBytes: f.Dispatch.ResumePendingBytes,
	}
	if f.WebSocket != nil {
		cfg.WebSocketPath = f.WebSocket.Path
		if cfg.WebSocketPath == "" {
			cfg.WebSocketPath = "/"
		}
	}
	var err error
	if f.Monitor != nil {
		cfg.MonitorAddr = f.Monitor.Addr
		if cfg.MonitorAddr == "" {
			cfg.MonitorAddr = defaultMonitorAddr
		}
		// Without a monitor block the variable means nothing here: gaebolg-cli reads it too.
		if cfg.MonitorToken, err = fromEnv(monitorTokenEnv, f.Monitor.Token); err != nil {
			return gaebolg.Config{}, err
		}
	}
	if cfg.Authenticate, err = authenticate(f.Auth); err != nil {
		return gaebolg.Config{}, err
	}

	if cfg.ConnectTimeout, err = duration("connect-timeout", &f.Stomp.ConnectTimeout); err != nil {
		return gaebolg.Config{}, err
	}
	if cfg.HeartbeatSend, err = duration("heartbeat-send", &f.Stomp.HeartbeatSend); err != nil {
		return gaebolg.Config{}, err
	}
	if cfg.HeartbeatReceive, err = duration("heartbeat-receive", &f.Stomp.HeartbeatReceive); err != nil {
		return gaebolg.Config{}, err
	}
	if cfg.IdleQueueTimeout, err = duration("idle-queue-timeout", &f.Dispatch.IdleQueueTimeout); err != nil {
		return gaebolg.Config{}, err
	}
	if f.TLS != nil {
		if cfg.TLSConfig, err = loadTLS(f.TLS); err != nil {
			return gaebolg.Config{}, err
		}
	}
	if cfg.Logger, cfg.LogLevel, err = logger(&f.Log); err != nil {
		return gaebolg.Config{}, err
	}
	return cfg, nil
}

// goType matches the part of a YAML error that names a type of this package, which means
// nothing to someone writing the file.
var goType = regexp.MustCompile(` (in|into) (type )?config\.\w+`)

// flatten puts the errors of a *yaml.TypeError on one line.
func flatten(err error) error {
	var te *yaml.TypeError
	if errors.As(err, &te) {
		return errors.New(goType.ReplaceAllString(strings.Join(te.Errors, "; "), ""))
	}
	return err
}

// duration reads a duration such as "10s" or "500ms", or "off", which it returns as -1.
// A key that is not there gives 0, the server's default. Zero and negative durations are
// errors, since "off" says what they would mean.
func duration(key string, n *yaml.Node) (time.Duration, error) {
	if n.Kind == 0 {
		return 0, nil
	}
	if n.Value == "off" {
		return -1, nil
	}
	d, err := time.ParseDuration(n.Value)
	if err != nil {
		return 0, fmt.Errorf("line %d: %s %q is not a duration such as 10s or 500ms, or off", n.Line, key, n.Value)
	}
	if d <= 0 {
		return 0, fmt.Errorf("line %d: %s is %v; use off to turn it off", n.Line, key, d)
	}
	return d, nil
}

// fromEnv returns the environment variable name if it is set, and otherwise value, which
// comes from the file. A variable that is set but empty is an error: a secret that did not
// arrive must not turn into a server without one.
func fromEnv(name, value string) (string, error) {
	v, ok := os.LookupEnv(name)
	switch {
	case !ok:
		return value, nil
	case v == "":
		return "", fmt.Errorf("%s is set but empty", name)
	case strings.ContainsAny(v, "\r\n"):
		return "", fmt.Errorf("%s has a line break, which no client can send", name)
	}
	return v, nil
}

// authenticate returns the function that checks a login and passcode against those of a and
// the environment, or nil when neither has any.
func authenticate(a *auth) (func(login, passcode string) bool, error) {
	var want auth
	if a != nil {
		want = *a
	}
	var err error
	if want.Login, err = fromEnv(loginEnv, want.Login); err != nil {
		return nil, err
	}
	if want.Passcode, err = fromEnv(passcodeEnv, want.Passcode); err != nil {
		return nil, err
	}
	if a == nil && want == (auth{}) {
		return nil, nil
	}
	if want.Login == "" || want.Passcode == "" {
		return nil, fmt.Errorf("auth needs both a login and a passcode, from the file or from %s and %s",
			loginEnv, passcodeEnv)
	}
	return func(login, passcode string) bool {
		// Both are compared, in constant time, so the time a refusal takes does not tell
		// which one was wrong.
		l := subtle.ConstantTimeCompare([]byte(login), []byte(want.Login))
		p := subtle.ConstantTimeCompare([]byte(passcode), []byte(want.Passcode))
		return l&p == 1
	}, nil
}

func loadTLS(t *tlsFiles) (*tls.Config, error) {
	if t.CertFile == "" || t.KeyFile == "" {
		return nil, errors.New("tls needs both cert-file and key-file")
	}
	cert, err := tls.LoadX509KeyPair(t.CertFile, t.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}}, nil
}

// logger returns a logger to standard error with the level and format of l, and the
// LevelVar its level is read from, so the level can change while the server runs. The
// defaults are info and text.
func logger(l *logging) (*slog.Logger, *slog.LevelVar, error) {
	level := new(slog.LevelVar)
	if l.Level.Kind != 0 {
		if err := level.UnmarshalText([]byte(l.Level.Value)); err != nil {
			return nil, nil, fmt.Errorf("line %d: log level %q is not debug, info, warn or error", l.Level.Line, l.Level.Value)
		}
	}
	opts := &slog.HandlerOptions{Level: level}

	switch format := l.Format.Value; format {
	case "", "text":
		return slog.New(slog.NewTextHandler(os.Stderr, opts)), level, nil
	case "json":
		return slog.New(slog.NewJSONHandler(os.Stderr, opts)), level, nil
	default:
		return nil, nil, fmt.Errorf("line %d: log format %q is not text or json", l.Format.Line, format)
	}
}
