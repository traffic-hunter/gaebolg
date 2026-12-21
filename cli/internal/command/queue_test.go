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
	"net/url"
	"strings"
	"sync"
	"testing"
)

// fakeQueues is a monitor that lists one queue and answers a change of a queue with a
// policy, or a purge with what it dropped; with refusal set, it answers changes with that
// status and error. It records the last change it was sent.
type fakeQueues struct {
	srv     *httptest.Server
	status  int    // of a refusal
	refusal string // an "error" to answer a change with

	mu      sync.Mutex
	changes int
	method  string
	path    string
	query   url.Values
	auth    string
	body    string
}

func newFakeQueues(t *testing.T) *fakeQueues {
	t.Helper()
	f := &fakeQueues{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/monitor/queues" {
			_, _ = io.WriteString(w, `[{"group":"b-team","destination":"/orders/eu","subscribers":1}]`)
			return
		}

		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.changes++
		f.method, f.path, f.query, f.auth, f.body = r.Method, r.URL.Path, r.URL.Query(), r.Header.Get("Authorization"), string(body)
		f.mu.Unlock()

		if f.refusal != "" {
			w.WriteHeader(f.status)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": f.refusal})
			return
		}
		switch r.URL.Path {
		case "/monitor/queues":
			_, _ = io.WriteString(w, `{"paused":true,"maxPendingBytes":65536,"resumePendingBytes":49152}`)
		case "/monitor/queues/purge":
			_, _ = io.WriteString(w, `{"messages":12,"bytes":4096}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

// last returns the last change: its method and path, its group and destination, and its
// body.
func (f *fakeQueues) last() (method, path, group, destination, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.method, f.path, f.query.Get("group"), f.query.Get("destination"), f.body
}

func (f *fakeQueues) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.changes
}

func TestQueueChanges(t *testing.T) {
	tests := []struct {
		args               []string
		method, path, body string
		out                string
	}{
		{[]string{"pause"}, http.MethodPatch, "/monitor/queues", `{"paused":true}`, "state                paused"},
		{[]string{"resume"}, http.MethodPatch, "/monitor/queues", `{"paused":false}`, "max pending bytes    65536 (64.0KiB)"},
		{[]string{"limit", "--max-pending-bytes", "65536"}, http.MethodPatch, "/monitor/queues",
			`{"maxPendingBytes":65536}`, "resume pending bytes 49152 (48.0KiB)"},
		{[]string{"limit", "--max-pending-bytes", "0", "--resume-pending-bytes", "0"}, http.MethodPatch, "/monitor/queues",
			`{"maxPendingBytes":0,"resumePendingBytes":0}`, "queue                b-team /orders/eu"},
		{[]string{"reset"}, http.MethodDelete, "/monitor/queues", "", "queue                b-team /orders/eu"},
		{[]string{"purge", "--yes"}, http.MethodPost, "/monitor/queues/purge", "",
			"Purged 12 messages, 4.0KiB, from b-team /orders/eu."},
	}
	for _, tc := range tests {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			f := newFakeQueues(t)

			args := append([]string{"queue"}, tc.args[0], "/orders/eu", "--group", "b-team",
				"--addr", f.srv.URL, "--token", "s3cret")
			code, out, errOut := run(append(args, tc.args[1:]...)...)
			if code != 0 {
				t.Fatalf("exit status %d, stderr %q", code, errOut)
			}
			if !strings.Contains(out, tc.out) {
				t.Errorf("the output has no %q:\n%s", tc.out, out)
			}
			method, path, group, destination, body := f.last()
			if method != tc.method || path != tc.path || group != "b-team" || destination != "/orders/eu" || body != tc.body {
				t.Errorf("sent %s %s for %q %q with %q; want %s %s for b-team /orders/eu with %q",
					method, path, group, destination, body, tc.method, tc.path, tc.body)
			}
			f.mu.Lock()
			auth := f.auth
			f.mu.Unlock()
			if auth != "Bearer s3cret" {
				t.Errorf("sent %q, want the token", auth)
			}
		})
	}
}

func TestQueueChangeOfTheDefaultGroup(t *testing.T) {
	f := newFakeQueues(t)

	code, out, errOut := run("queue", "pause", "/orders", "--addr", f.srv.URL)
	if code != 0 {
		t.Fatalf("exit status %d, stderr %q", code, errOut)
	}
	if _, _, group, _, _ := f.last(); group != "" {
		t.Errorf("sent group %q, want none", group)
	}
	if !strings.Contains(out, "default /orders") {
		t.Errorf("the output does not name the default group:\n%s", out)
	}
}

func TestQueuePurgeNeedsYesWithoutATerminal(t *testing.T) {
	f := newFakeQueues(t)

	code, out, errOut := run("queue", "purge", "/orders", "--addr", f.srv.URL)
	if code != 2 || !strings.Contains(errOut, "--yes") {
		t.Errorf("exit status %d, stderr %q; want 2 and a request for --yes", code, errOut)
	}
	if out != "" || f.count() != 0 {
		t.Errorf("stdout %q and %d requests, want neither", out, f.count())
	}
}

func TestQueueLimitNeedsAFlag(t *testing.T) {
	f := newFakeQueues(t)

	code, _, errOut := run("queue", "limit", "/orders", "--addr", f.srv.URL)
	if code != 2 || !strings.Contains(errOut, "--max-pending-bytes") {
		t.Errorf("exit status %d, stderr %q; want 2 and the flags to give", code, errOut)
	}
	if f.count() != 0 {
		t.Errorf("sent %d requests, want none", f.count())
	}
}

func TestQueueChangesReportARefusal(t *testing.T) {
	for _, tc := range []struct {
		status int
		reason string
		args   []string
	}{
		{http.StatusForbidden, "queues can be changed only when the monitor has a token", []string{"pause", "/orders"}},
		{http.StatusBadRequest, "gaebolg: MaxPendingBytes is -1; it cannot be negative",
			[]string{"limit", "/orders", "--max-pending-bytes", "-1"}},
		{http.StatusNotFound, "the destination has no subscribers, so no queue", []string{"purge", "/orders", "--yes"}},
	} {
		f := newFakeQueues(t)
		f.status, f.refusal = tc.status, tc.reason

		code, out, errOut := run(append(append([]string{"queue"}, tc.args...), "--addr", f.srv.URL)...)
		if code != 1 || !strings.Contains(errOut, tc.reason) {
			t.Errorf("%v: exit status %d, stderr %q; want 1 and the server's reason", tc.args, code, errOut)
		}
		if out != "" {
			t.Errorf("%v: stdout %q, want nothing", tc.args, out)
		}
	}
}

func TestQueueChangesRefuseBadArguments(t *testing.T) {
	f := newFakeQueues(t)
	for _, args := range [][]string{
		{"queue", "pause"},
		{"queue", "pause", "/orders", "/payments"},
		{"queue", "resume", "/orders", "--group", "not a group!"},
		{"queue", "reset", ""},
		{"queue", "limit", "/orders", "--max-pending-bytes", "many"},
		{"queue", "purge"},
		{"queue", "pause", "/orders/*"},
		{"queue", "purge", "/**", "--yes"},
	} {
		if code, _, _ := run(append(args, "--addr", f.srv.URL)...); code != 2 {
			t.Errorf("%v: exit status %d, want 2", args, code)
		}
	}
	if f.count() != 0 {
		t.Errorf("sent %d requests, want none", f.count())
	}
}

func TestMenuChangesAQueue(t *testing.T) {
	f := newFakeQueues(t)
	p := &scripted{
		choices: []string{choiceChangeQueue, choiceChangeQueue},
		changes: []queueChange{{group: "b-team", destination: "/orders/eu", action: actionPause}},
	}

	out, _, err := runScripted(t, f.srv.URL, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.offered) != 1 || p.offered[0].Destination != "/orders/eu" {
		t.Errorf("offered %+v, want the queue the monitor lists", p.offered)
	}
	if method, _, group, destination, body := f.last(); method != http.MethodPatch || group != "b-team" ||
		destination != "/orders/eu" || body != `{"paused":true}` {
		t.Errorf("sent %s for %q %q with %q, want a pause of b-team /orders/eu", method, group, destination, body)
	}
	if !strings.Contains(out, "state                paused") {
		t.Errorf("the policy was not shown:\n%s", out)
	}
	// The second time nothing was chosen, so nothing more was sent.
	if f.count() != 1 || p.asked != 3 {
		t.Errorf("%d changes and asked %d times, want 1 and 3", f.count(), p.asked)
	}
}

func TestMenuKeepsGoingWhenAQueueCannotBeChanged(t *testing.T) {
	f := newFakeQueues(t)
	f.status, f.refusal = http.StatusForbidden, "queues can be changed only when the monitor has a token"
	p := &scripted{
		choices: []string{choiceChangeQueue},
		changes: []queueChange{{destination: "/orders/eu", action: actionReset}},
	}

	_, errOut, err := runScripted(t, f.srv.URL, p, true)
	if err != nil {
		t.Fatalf("menu ended with %v", err)
	}
	if !strings.Contains(errOut, f.refusal) {
		t.Errorf("stderr %q, want the server's reason", errOut)
	}
	if p.asked != 2 {
		t.Errorf("asked %d times, want 2", p.asked)
	}
}
