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
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// patch sends a PATCH of /monitor/settings with body and the given Authorization header,
// if any.
func patch(t *testing.T, h http.Handler, body, auth string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodPatch, "/monitor/settings", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestGetSettings(t *testing.T) {
	src := newFake()
	for _, token := range []string{"", "s3cret"} {
		rec := get(t, NewHandler(src, token), "/monitor/settings", "Bearer "+token)
		if rec.Code != http.StatusOK {
			t.Fatalf("token %q: status %d, want 200", token, rec.Code)
		}
		if got := decode[Settings](t, rec); got != src.settings {
			t.Errorf("token %q: got %+v, want %+v", token, got, src.settings)
		}
	}

	// The field names and the forms of the values are what a client reads.
	body := get(t, NewHandler(src, ""), "/monitor/settings", "").Body.String()
	for _, part := range []string{`"log":{"level":"INFO"}`, `"stomp":{`, `"maxFrameSize":1048576`,
		`"connectTimeout":"10s"`, `"heartbeatSend":"1s"`, `"heartbeatReceive":"1s"`, `"maxSubscriptions":1000`,
		`"dispatch":{"maxPendingBytes":0,"resumePendingBytes":0}`} {
		if !strings.Contains(body, part) {
			t.Errorf("the settings have no %s: %s", part, body)
		}
	}
}

func TestPatchSettingsChangesWhatItNames(t *testing.T) {
	src := newFake()
	h := NewHandler(src, "s3cret")

	rec := patch(t, h, `{"log":{"level":"debug"},"stomp":{"connectTimeout":"off","maxSubscriptions":5},
		"dispatch":{"maxPendingBytes":4096}}`, "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", rec.Code, rec.Body)
	}

	want := newFake().settings
	want.Log.Level = slog.LevelDebug
	want.Stomp.ConnectTimeout = Off
	want.Stomp.MaxSubscriptions = 5
	want.Dispatch.MaxPendingBytes = 4096
	if got := decode[Settings](t, rec); got != want {
		t.Errorf("the answer is %+v, want %+v", got, want)
	}
	if src.settings != want {
		t.Errorf("the settings are %+v, want %+v", src.settings, want)
	}
	// httptest gives every request this address.
	if src.from != "192.0.2.1:1234" {
		t.Errorf("the update came from %q, want 192.0.2.1:1234", src.from)
	}

	// An empty object changes nothing.
	rec = patch(t, h, `{}`, "Bearer s3cret")
	if got := decode[Settings](t, rec); rec.Code != http.StatusOK || got != want {
		t.Errorf("an empty object: status %d and %+v, want 200 and %+v", rec.Code, got, want)
	}
}

func TestPatchSettingsNeedsAToken(t *testing.T) {
	src := newFake()
	h := NewHandler(src, "")

	rec := patch(t, h, `{"stomp":{"maxSubscriptions":5}}`, "")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status %d, want 403", rec.Code)
	}
	if got := decode[map[string]string](t, rec); !strings.Contains(got["error"], "token") {
		t.Errorf("body %v, want an error that names the token", got)
	}
	if src.updates != 0 {
		t.Errorf("UpdateSettings was called %d times, want none", src.updates)
	}
}

func TestPatchSettingsRefusesABadBody(t *testing.T) {
	bad := map[string]string{
		"not JSON":                 `{"stomp":`,
		"an array":                 `[]`,
		"an unknown section":       `{"queues":{}}`,
		"an unknown key":           `{"stomp":{"maxFrames":5}}`,
		"a number as a string":     `{"stomp":{"maxFrameSize":"big"}}`,
		"a duration with no unit":  `{"stomp":{"connectTimeout":"10"}}`,
		"a duration as a number":   `{"stomp":{"connectTimeout":10}}`,
		"a zero duration":          `{"stomp":{"heartbeatSend":"0s"}}`,
		"a negative duration":      `{"stomp":{"heartbeatSend":"-1s"}}`,
		"an unknown log level":     `{"log":{"level":"loud"}}`,
		"two objects":              `{}{}`,
		"a body over 64 KiB":       `{"log":{"level":"info"}}` + strings.Repeat(" ", 64<<10),
		"one bad key among good":   `{"stomp":{"maxSubscriptions":5,"connectTimeout":"soon"}}`,
		"an empty body":            ``,
		"a key in the wrong place": `{"log":{"maxFrameSize":5}}`,
	}
	for name, body := range bad {
		t.Run(name, func(t *testing.T) {
			src := newFake()
			rec := patch(t, NewHandler(src, "s3cret"), body, "Bearer s3cret")
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status %d, want 400: %s", rec.Code, rec.Body)
			}
			if got := decode[map[string]string](t, rec); got["error"] == "" {
				t.Errorf("body %v, want an error", got)
			}
			if src.updates != 0 || src.settings != newFake().settings {
				t.Errorf("the settings were updated %d times, to %+v", src.updates, src.settings)
			}
		})
	}
}

func TestPatchSettingsReportsWhatTheServerRefused(t *testing.T) {
	src := newFake()
	src.refuse = errors.New("gaebolg: MaxSubscriptions is -1; it cannot be negative")

	rec := patch(t, NewHandler(src, "s3cret"), `{"stomp":{"maxSubscriptions":-1}}`, "Bearer s3cret")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", rec.Code)
	}
	if got := decode[map[string]string](t, rec); got["error"] != src.refuse.Error() {
		t.Errorf("body %v, want the error %q", got, src.refuse)
	}
}

func TestDurationJSON(t *testing.T) {
	for _, tc := range []struct {
		d    Duration
		json string
	}{
		{Duration(10 * time.Second), `"10s"`},
		{Duration(1500 * time.Millisecond), `"1.5s"`},
		{Duration(90 * time.Second), `"1m30s"`},
		{Off, `"off"`},
	} {
		b, err := json.Marshal(tc.d)
		if err != nil || string(b) != tc.json {
			t.Errorf("Marshal(%v) = %s, %v; want %s", time.Duration(tc.d), b, err, tc.json)
		}
		var back Duration
		if err := json.Unmarshal(b, &back); err != nil || back != tc.d {
			t.Errorf("Unmarshal(%s) = %v, %v; want %v", b, time.Duration(back), err, time.Duration(tc.d))
		}
	}
}
