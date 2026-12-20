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

package monitor

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

// maxPatchBytes is the largest body a PATCH of the settings may have.
const maxPatchBytes = 64 << 10

// Settings are the settings of the server that can change while it runs. They have the
// sections of the settings file.
type Settings struct {
	Log      LogSettings      `json:"log"`
	Stomp    StompSettings    `json:"stomp"`
	Dispatch DispatchSettings `json:"dispatch"`
}

// LogSettings is how the server logs.
type LogSettings struct {
	Level slog.Level `json:"level"` // DEBUG, INFO, WARN or ERROR; any case is read
}

// StompSettings are the limits of the connections made from now on.
type StompSettings struct {
	MaxFrameSize     int      `json:"maxFrameSize"`
	ConnectTimeout   Duration `json:"connectTimeout"`
	HeartbeatSend    Duration `json:"heartbeatSend"`
	HeartbeatReceive Duration `json:"heartbeatReceive"`
	MaxSubscriptions int      `json:"maxSubscriptions"`
}

// DispatchSettings are the limits of the queues made from now on. 0 is no limit.
type DispatchSettings struct {
	MaxPendingBytes    int `json:"maxPendingBytes"`
	ResumePendingBytes int `json:"resumePendingBytes"`
}

// Duration is a time limit, written in JSON as in the settings file: a string such as
// "10s" or "500ms", or "off".
type Duration time.Duration

// Off is a Duration that turns its limit off.
const Off Duration = -1

// MarshalJSON writes d as "off" when it is negative, and as Go writes a time.Duration
// otherwise.
func (d Duration) MarshalJSON() ([]byte, error) {
	if d < 0 {
		return []byte(`"off"`), nil
	}
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON reads "off" or a positive duration with a unit. Zero and negative
// durations are errors, since "off" says what they would mean.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("a duration is a string such as \"10s\" or \"off\", not %s", b)
	}
	if s == "off" {
		*d = Off
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil || v <= 0 {
		return fmt.Errorf("%q is not a duration such as 10s or 500ms, or off", s)
	}
	*d = Duration(v)
	return nil
}

// patchSettings answers a PATCH of the settings: it changes the settings the body names
// and answers with all of them. Only a monitor with a token takes one.
func patchSettings(src Source, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if token == "" {
			writeError(w, http.StatusForbidden, "settings can be changed only when the monitor has a token")
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPatchBytes))
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("read the body: %v", err))
			return
		}
		// Decoding the body once here checks it, so the decoding under the update, onto
		// the settings in effect, cannot fail.
		const invalid = "the settings are not valid"
		if err := decodePatch(body, new(Settings), invalid); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		settings, err := src.UpdateSettings(func(s *Settings) { _ = decodePatch(body, s, invalid) }, r.RemoteAddr)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, settings)
	}
}

// decodePatch decodes the JSON object in body onto v. Keys that are not in body leave the
// fields of v as they are. An error starts with invalid.
func decodePatch(body []byte, v any, invalid string) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%s: %w", invalid, err)
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%s: the body holds more than one JSON value", invalid)
	}
	return nil
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
