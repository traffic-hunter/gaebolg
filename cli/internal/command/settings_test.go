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

package command

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// settingsJSON is what the fake settings monitor answers with.
const settingsJSON = `{"log":{"level":"INFO"},"stomp":{"maxFrameSize":1048576,"connectTimeout":"10s",
	"heartbeatSend":"1s","heartbeatReceive":"1s","maxSubscriptions":50},
	"dispatch":{"maxPendingBytes":0,"resumePendingBytes":0}}`

// fakeSettings is a monitor that answers GET and PATCH of the settings with status and
// settingsJSON, or with refusal when it is set, and records the last request.
type fakeSettings struct {
	srv     *httptest.Server
	refusal string // an "error" to answer a PATCH with, as a 400

	mu     sync.Mutex
	method string
	auth   string
	body   []byte
}

func newFakeSettings(t *testing.T) *fakeSettings {
	t.Helper()
	f := &fakeSettings{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.method, f.auth, f.body = r.Method, r.Header.Get("Authorization"), body
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/monitor/settings" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodPatch && f.refusal != "" {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": f.refusal})
			return
		}
		_, _ = io.WriteString(w, settingsJSON)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeSettings) last() (method, auth string, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.method, f.auth, f.body
}

func TestSettingsShowsTheSettings(t *testing.T) {
	f := newFakeSettings(t)

	code, out, errOut := run("settings", "--addr", f.srv.URL)
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	for _, want := range []string{"Gaebolg Settings", "log level            INFO", "max subscriptions    50",
		"max pending bytes    none"} {
		if !strings.Contains(out, want) {
			t.Errorf("the output has no %q:\n%s", want, out)
		}
	}
	if method, _, _ := f.last(); method != http.MethodGet {
		t.Errorf("sent %s, want GET", method)
	}
}

func TestSettingsSetSendsOnlyTheFlagsGiven(t *testing.T) {
	f := newFakeSettings(t)

	code, out, errOut := run("settings", "set", "--addr", f.srv.URL, "--token", "s3cret",
		"--log-level", "debug", "--connect-timeout", "off", "--max-subscriptions", "5", "--max-pending-bytes", "0")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if !strings.Contains(out, "Gaebolg Settings") {
		t.Errorf("the settings were not shown after the change:\n%s", out)
	}

	method, auth, body := f.last()
	if method != http.MethodPatch || auth != "Bearer s3cret" {
		t.Errorf("sent %s with %q, want PATCH with the token", method, auth)
	}
	var got, want any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("the body %q: %v", body, err)
	}
	_ = json.Unmarshal([]byte(`{"log":{"level":"debug"},"stomp":{"connectTimeout":"off","maxSubscriptions":5},
		"dispatch":{"maxPendingBytes":0}}`), &want)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the body is %s, want %v", body, want)
	}
}

func TestSettingsSetEveryFlag(t *testing.T) {
	f := newFakeSettings(t)

	code, _, errOut := run("settings", "set", "--addr", f.srv.URL,
		"--log-level", "warn", "--max-frame-size", "4096", "--connect-timeout", "3s", "--heartbeat-send", "2s",
		"--heartbeat-receive", "off", "--max-subscriptions", "7", "--max-pending-bytes", "1000",
		"--resume-pending-bytes", "500")
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	_, _, body := f.last()
	var got, want any
	_ = json.Unmarshal(body, &got)
	_ = json.Unmarshal([]byte(`{"log":{"level":"warn"},"stomp":{"maxFrameSize":4096,"connectTimeout":"3s",
		"heartbeatSend":"2s","heartbeatReceive":"off","maxSubscriptions":7},
		"dispatch":{"maxPendingBytes":1000,"resumePendingBytes":500}}`), &want)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the body is %s, want %v", body, want)
	}
}

func TestSettingsSetNeedsAFlag(t *testing.T) {
	f := newFakeSettings(t)

	code, _, errOut := run("settings", "set", "--addr", f.srv.URL)
	if code != 2 || !strings.Contains(errOut, "name at least one setting") {
		t.Errorf("exit status %d, stderr %q; want 2 and a request for a setting", code, errOut)
	}
	if method, _, _ := f.last(); method != "" {
		t.Errorf("sent a %s with no setting", method)
	}
}

func TestSettingsSetReportsARefusal(t *testing.T) {
	f := newFakeSettings(t)
	f.refusal = "settings can be changed only when the monitor has a token"

	code, out, errOut := run("settings", "set", "--addr", f.srv.URL, "--max-subscriptions", "5")
	if code != 1 || !strings.Contains(errOut, f.refusal) {
		t.Errorf("exit status %d, stderr %q; want 1 and the server's reason", code, errOut)
	}
	if out != "" {
		t.Errorf("stdout %q, want nothing", out)
	}
}

func TestSettingsRefuseBadFlags(t *testing.T) {
	for _, args := range [][]string{
		{"settings", "set", "--max-subscriptions", "many"},
		{"settings", "set", "--max-frame-size", "1.5"},
		{"settings", "extra"},
		{"settings", "set", "extra", "--log-level", "debug"},
	} {
		if code, _, _ := run(args...); code != 2 {
			t.Errorf("%v: exit status %d, want 2", args, code)
		}
	}
}

func TestMenuShowsTheSettingsAndAsksAgain(t *testing.T) {
	f := newFakeSettings(t)
	p := &scripted{choices: []string{choiceSettings}}

	out, _, err := runScripted(t, f.srv.URL, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Gaebolg Settings") {
		t.Errorf("the settings were not shown:\n%s", out)
	}
	if p.asked != 2 {
		t.Errorf("asked %d times, want 2", p.asked)
	}
}

func TestMenuKeepsGoingWhenTheSettingsCannotBeRead(t *testing.T) {
	p := &scripted{choices: []string{choiceSettings}}

	_, errOut, err := runScripted(t, unreachable(t), p, true)
	if err != nil {
		t.Fatalf("menu ended with %v", err)
	}
	if errOut == "" {
		t.Error("the failure was not reported")
	}
	if p.asked != 2 {
		t.Errorf("asked %d times, want 2", p.asked)
	}
}
