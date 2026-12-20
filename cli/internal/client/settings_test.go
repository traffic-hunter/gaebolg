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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"
)

// request is what a test server was sent.
type request struct {
	method, path, auth, contentType string
	body                            []byte
	query                           url.Values
}

// record starts a server that answers every request with status and body, and sends what
// it was sent on the channel it returns.
func record(t *testing.T, status int, body string) (*httptest.Server, <-chan request) {
	t.Helper()
	got := make(chan request, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- request{r.Method, r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Content-Type"), b, r.URL.Query()}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func fixtureSettings(t *testing.T) (string, Settings) {
	t.Helper()
	raw, err := os.ReadFile(settingsFixture)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw), Settings{
		Log: LogSettings{Level: "DEBUG"},
		Stomp: StompSettings{MaxFrameSize: 65536, ConnectTimeout: "5s", HeartbeatSend: "2s",
			HeartbeatReceive: "off", MaxSubscriptions: 50},
		Dispatch: DispatchSettings{MaxPendingBytes: 1048576, ResumePendingBytes: 786432},
	}
}

func TestSettings(t *testing.T) {
	raw, want := fixtureSettings(t)
	srv, got := record(t, http.StatusOK, raw)

	s, err := New(srv.URL, "s3cret", time.Second).Settings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if s != want {
		t.Errorf("settings %+v, want %+v", s, want)
	}
	r := <-got
	if r.method != http.MethodGet || r.path != "/monitor/settings" || r.auth != "Bearer s3cret" {
		t.Errorf("request %s %s with %q, want GET /monitor/settings with the token", r.method, r.path, r.auth)
	}
}

func TestUpdateSettings(t *testing.T) {
	raw, want := fixtureSettings(t)
	srv, got := record(t, http.StatusOK, raw)

	level, timeout, subs, pending := "debug", "off", 50, 0
	s, err := New(srv.URL, "s3cret", time.Second).UpdateSettings(context.Background(), SettingsChange{
		LogLevel:         &level,
		ConnectTimeout:   &timeout,
		MaxSubscriptions: &subs,
		MaxPendingBytes:  &pending,
	})
	if err != nil {
		t.Fatal(err)
	}
	if s != want {
		t.Errorf("settings %+v, want %+v", s, want)
	}

	r := <-got
	if r.method != http.MethodPatch || r.path != "/monitor/settings" || r.auth != "Bearer s3cret" ||
		r.contentType != "application/json" {
		t.Errorf("request %s %s with %q and %q, want a JSON PATCH of /monitor/settings with the token",
			r.method, r.path, r.auth, r.contentType)
	}
	// Only the settings named are sent, each in its section; a zero value is still named.
	var body, wantBody any
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatalf("the body %q: %v", r.body, err)
	}
	_ = json.Unmarshal([]byte(`{"log":{"level":"debug"},"stomp":{"connectTimeout":"off","maxSubscriptions":50},
		"dispatch":{"maxPendingBytes":0}}`), &wantBody)
	if !reflect.DeepEqual(body, wantBody) {
		t.Errorf("the body is %s, want %v", r.body, wantBody)
	}
}

func TestSettingsChangeEveryField(t *testing.T) {
	level, d1, d2, d3 := "warn", "1s", "2s", "3s"
	n1, n2, n3, n4 := 1, 2, 3, 4
	c := SettingsChange{&level, &n1, &d1, &d2, &d3, &n2, &n3, &n4}
	if c.Empty() {
		t.Error("a change of every field is empty")
	}
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"dispatch":{"maxPendingBytes":3,"resumePendingBytes":4},"log":{"level":"warn"},` +
		`"stomp":{"connectTimeout":"1s","heartbeatReceive":"3s","heartbeatSend":"2s","maxFrameSize":1,"maxSubscriptions":2}}`
	if string(b) != want {
		t.Errorf("Marshal = %s\nwant      %s", b, want)
	}

	if !(SettingsChange{}).Empty() {
		t.Error("the zero change is not empty")
	}
}

func TestUpdateSettingsRefusesAnEmptyChange(t *testing.T) {
	srv, got := record(t, http.StatusOK, "{}")

	_, err := New(srv.URL, "", time.Second).UpdateSettings(context.Background(), SettingsChange{})
	if !errors.Is(err, ErrNoChange) {
		t.Errorf("error %v, want ErrNoChange", err)
	}
	select {
	case r := <-got:
		t.Errorf("an empty change reached the server: %+v", r)
	default:
	}
}

func TestUpdateSettingsReportsTheServersReason(t *testing.T) {
	srv, _ := record(t, http.StatusForbidden,
		`{"error":"settings can be changed only when the monitor has a token"}`)

	subs := 5
	_, err := New(srv.URL, "", time.Second).UpdateSettings(context.Background(), SettingsChange{MaxSubscriptions: &subs})
	var se *StatusError
	if !errors.As(err, &se) || se.Code != http.StatusForbidden ||
		se.Reason != "settings can be changed only when the monitor has a token" {
		t.Errorf("error %v, want 403 with the server's reason", err)
	}
}
