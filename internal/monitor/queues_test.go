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
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

// queueRequest sends a request for path about destination in group, with body and the
// given Authorization header, if any. An empty destination is left out of the query.
func queueRequest(t *testing.T, h http.Handler, method, path, group, destination, body, auth string) *httptest.ResponseRecorder {
	t.Helper()

	q := url.Values{}
	if group != "" {
		q.Set("group", group)
	}
	if destination != "" {
		q.Set("destination", destination)
	}
	req := httptest.NewRequest(method, path+"?"+q.Encode(), strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPatchQueueChangesWhatItNames(t *testing.T) {
	src := newFake()
	h := NewHandler(src, "s3cret")

	rec := queueRequest(t, h, http.MethodPatch, "/monitor/queues", "b-team", "/orders/eu",
		`{"paused":true}`, "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", rec.Code, rec.Body)
	}
	want := QueuePolicy{Paused: true, MaxPendingBytes: 100, ResumePendingBytes: 75}
	if got := decode[QueuePolicy](t, rec); got != want {
		t.Errorf("the answer is %+v, want %+v", got, want)
	}
	if src.policy != want || src.group != "b-team" || src.destination != "/orders/eu" || src.from != "192.0.2.1:1234" {
		t.Errorf("the policy of %q %q from %q is %+v, want %+v of b-team /orders/eu from 192.0.2.1:1234",
			src.group, src.destination, src.from, src.policy, want)
	}

	// The group can be left out, and an empty object changes nothing.
	rec = queueRequest(t, h, http.MethodPatch, "/monitor/queues", "", "/orders", `{}`, "Bearer s3cret")
	if got := decode[QueuePolicy](t, rec); rec.Code != http.StatusOK || got != want || src.group != "" {
		t.Errorf("an empty object: status %d, %+v for group %q; want 200, %+v and no group", rec.Code, got, src.group, want)
	}

	rec = queueRequest(t, h, http.MethodPatch, "/monitor/queues", "", "/orders",
		`{"maxPendingBytes":10,"resumePendingBytes":5}`, "Bearer s3cret")
	want = QueuePolicy{Paused: true, MaxPendingBytes: 10, ResumePendingBytes: 5}
	if got := decode[QueuePolicy](t, rec); rec.Code != http.StatusOK || got != want {
		t.Errorf("new limits: status %d and %+v, want 200 and %+v", rec.Code, got, want)
	}
}

func TestResetQueue(t *testing.T) {
	src := newFake()
	src.policy.Paused = true

	rec := queueRequest(t, NewHandler(src, "s3cret"), http.MethodDelete, "/monitor/queues", "b-team", "/orders",
		"", "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", rec.Code, rec.Body)
	}
	want := QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75}
	if got := decode[QueuePolicy](t, rec); got != want {
		t.Errorf("the answer is %+v, want %+v", got, want)
	}
	if src.resets != 1 || src.group != "b-team" || src.destination != "/orders" || src.from != "192.0.2.1:1234" {
		t.Errorf("%d resets of %q %q from %q, want one of b-team /orders from 192.0.2.1:1234",
			src.resets, src.group, src.destination, src.from)
	}
}

func TestPurgeQueue(t *testing.T) {
	src := newFake()
	h := NewHandler(src, "s3cret")

	rec := queueRequest(t, h, http.MethodPost, "/monitor/queues/purge", "", "/orders", "", "Bearer s3cret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", rec.Code, rec.Body)
	}
	if got := decode[Purged](t, rec); got != src.purged {
		t.Errorf("the answer is %+v, want %+v", got, src.purged)
	}
	if src.destination != "/orders" || src.from != "192.0.2.1:1234" {
		t.Errorf("purged %q from %q, want /orders from 192.0.2.1:1234", src.destination, src.from)
	}

	src.refuseQueue = ErrNoQueue
	rec = queueRequest(t, h, http.MethodPost, "/monitor/queues/purge", "", "/orders", "", "Bearer s3cret")
	if rec.Code != http.StatusNotFound {
		t.Errorf("no queue: status %d, want 404", rec.Code)
	}
	if got := decode[map[string]string](t, rec); got["error"] != ErrNoQueue.Error() {
		t.Errorf("no queue: body %v, want the error %q", got, ErrNoQueue)
	}

	src.refuseQueue = errors.New("dispatch: invalid group")
	rec = queueRequest(t, h, http.MethodPost, "/monitor/queues/purge", "bad!", "/orders", "", "Bearer s3cret")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("an invalid group: status %d, want 400", rec.Code)
	}
}

func TestQueueChangesNeedATokenAndADestination(t *testing.T) {
	requests := []struct{ method, path, body string }{
		{http.MethodPatch, "/monitor/queues", `{"paused":true}`},
		{http.MethodDelete, "/monitor/queues", ""},
		{http.MethodPost, "/monitor/queues/purge", ""},
	}
	for _, r := range requests {
		src := newFake()
		rec := queueRequest(t, NewHandler(src, ""), r.method, r.path, "", "/orders", r.body, "")
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s %s without a token: status %d, want 403", r.method, r.path, rec.Code)
		}
		if got := decode[map[string]string](t, rec); !strings.Contains(got["error"], "token") {
			t.Errorf("%s %s without a token: body %v, want an error that names the token", r.method, r.path, got)
		}

		rec = queueRequest(t, NewHandler(src, "s3cret"), r.method, r.path, "", "/orders", r.body, "Bearer wrong")
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s with a wrong token: status %d, want 401", r.method, r.path, rec.Code)
		}

		rec = queueRequest(t, NewHandler(src, "s3cret"), r.method, r.path, "", "", r.body, "Bearer s3cret")
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s %s without a destination: status %d, want 400", r.method, r.path, rec.Code)
		}
		if got := decode[map[string]string](t, rec); !strings.Contains(got["error"], "destination") {
			t.Errorf("%s %s without a destination: body %v, want an error that names it", r.method, r.path, got)
		}

		if src.queueCalls != 0 {
			t.Errorf("%s %s: the source was called %d times, want none", r.method, r.path, src.queueCalls)
		}
	}
}

func TestPatchQueueRefusesABadBody(t *testing.T) {
	bad := map[string]string{
		"not JSON":             `{"paused":`,
		"an array":             `[]`,
		"an unknown key":       `{"pause":true}`,
		"a number as a string": `{"maxPendingBytes":"big"}`,
		"a bool as a string":   `{"paused":"yes"}`,
		"two objects":          `{}{}`,
		"a body over 64 KiB":   `{"paused":true}` + strings.Repeat(" ", 64<<10),
		"an empty body":        ``,
	}
	for name, body := range bad {
		t.Run(name, func(t *testing.T) {
			src := newFake()
			rec := queueRequest(t, NewHandler(src, "s3cret"), http.MethodPatch, "/monitor/queues", "", "/orders",
				body, "Bearer s3cret")
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status %d, want 400: %s", rec.Code, rec.Body)
			}
			if got := decode[map[string]string](t, rec); got["error"] == "" {
				t.Errorf("body %v, want an error", got)
			}
			if src.queueCalls != 0 || src.policy != newFake().policy {
				t.Errorf("the policy was changed %d times, to %+v", src.queueCalls, src.policy)
			}
		})
	}
}

func TestQueueChangesReportWhatTheServerRefused(t *testing.T) {
	src := newFake()
	src.refuseQueue = errors.New("gaebolg: MaxPendingBytes is -1; it cannot be negative")
	h := NewHandler(src, "s3cret")

	rec := queueRequest(t, h, http.MethodPatch, "/monitor/queues", "", "/orders", `{"maxPendingBytes":-1}`, "Bearer s3cret")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("PATCH: status %d, want 400", rec.Code)
	}
	if got := decode[map[string]string](t, rec); got["error"] != src.refuseQueue.Error() {
		t.Errorf("PATCH: body %v, want the error %q", got, src.refuseQueue)
	}
	if src.policy != newFake().policy {
		t.Errorf("the policy is %+v, want it unchanged", src.policy)
	}

	rec = queueRequest(t, h, http.MethodDelete, "/monitor/queues", "", "/orders", "", "Bearer s3cret")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("DELETE: status %d, want 400", rec.Code)
	}
}

func TestQueuePolicyMatchesTheFixture(t *testing.T) {
	checkFixture[QueuePolicy](t, "testdata/queue-policy.json")
}

func TestPurgedMatchesTheFixture(t *testing.T) {
	checkFixture[Purged](t, "testdata/purged.json")
}
