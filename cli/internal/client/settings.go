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

package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
)

// ErrNoChange is returned by UpdateSettings and UpdateQueue for a change that names
// nothing to change.
var ErrNoChange = errors.New("nothing to change")

// Settings are the settings of the server that can change while it runs. Durations and
// the log level are kept as the server writes them, such as "10s", "off" and "INFO".
type Settings struct {
	Log      LogSettings      `json:"log"`
	Stomp    StompSettings    `json:"stomp"`
	Dispatch DispatchSettings `json:"dispatch"`
}

// LogSettings is how the server logs.
type LogSettings struct {
	Level string `json:"level"`
}

// StompSettings are the limits of the connections made from now on.
type StompSettings struct {
	MaxFrameSize     int    `json:"maxFrameSize"`
	ConnectTimeout   string `json:"connectTimeout"`
	HeartbeatSend    string `json:"heartbeatSend"`
	HeartbeatReceive string `json:"heartbeatReceive"`
	MaxSubscriptions int    `json:"maxSubscriptions"`
}

// DispatchSettings are the limits of the queues made from now on. 0 is no limit.
type DispatchSettings struct {
	MaxPendingBytes    int `json:"maxPendingBytes"`
	ResumePendingBytes int `json:"resumePendingBytes"`
}

// SettingsChange names the settings to change and their new values; a nil field is left
// as it is. Durations are written as the server reads them, such as "10s" or "off", and the
// log level as debug, info, warn or error. The server checks the values.
type SettingsChange struct {
	LogLevel           *string
	MaxFrameSize       *int
	ConnectTimeout     *string
	HeartbeatSend      *string
	HeartbeatReceive   *string
	MaxSubscriptions   *int
	MaxPendingBytes    *int
	ResumePendingBytes *int
}

// Empty reports whether c names no setting.
func (c SettingsChange) Empty() bool {
	return c == SettingsChange{}
}

// MarshalJSON writes c as the body of a PATCH: the settings it names, each in its section.
func (c SettingsChange) MarshalJSON() ([]byte, error) {
	body := map[string]map[string]any{}
	put := func(section, key string, v any) {
		if body[section] == nil {
			body[section] = map[string]any{}
		}
		body[section][key] = v
	}
	if c.LogLevel != nil {
		put("log", "level", *c.LogLevel)
	}
	if c.MaxFrameSize != nil {
		put("stomp", "maxFrameSize", *c.MaxFrameSize)
	}
	if c.ConnectTimeout != nil {
		put("stomp", "connectTimeout", *c.ConnectTimeout)
	}
	if c.HeartbeatSend != nil {
		put("stomp", "heartbeatSend", *c.HeartbeatSend)
	}
	if c.HeartbeatReceive != nil {
		put("stomp", "heartbeatReceive", *c.HeartbeatReceive)
	}
	if c.MaxSubscriptions != nil {
		put("stomp", "maxSubscriptions", *c.MaxSubscriptions)
	}
	if c.MaxPendingBytes != nil {
		put("dispatch", "maxPendingBytes", *c.MaxPendingBytes)
	}
	if c.ResumePendingBytes != nil {
		put("dispatch", "resumePendingBytes", *c.ResumePendingBytes)
	}
	return json.Marshal(body)
}

// Settings returns the settings in effect.
func (c *Client) Settings(ctx context.Context) (Settings, error) {
	var s Settings
	err := c.do(ctx, http.MethodGet, "/monitor/settings", nil, &s)
	return s, err
}

// UpdateSettings changes the settings change names and returns all of them as they are
// then. The monitor takes a change only when it has a token. A change the server refuses
// changes nothing and comes back as a *StatusError with the server's reason.
func (c *Client) UpdateSettings(ctx context.Context, change SettingsChange) (Settings, error) {
	if change.Empty() {
		return Settings{}, ErrNoChange
	}
	body, err := json.Marshal(change)
	if err != nil {
		return Settings{}, err
	}
	var s Settings
	err = c.do(ctx, http.MethodPatch, "/monitor/settings", body, &s)
	return s, err
}
