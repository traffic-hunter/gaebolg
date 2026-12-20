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
	"errors"
	"net/http"
	"os"
	"testing"
	"time"
)

// The fixtures of a queue policy and of a purge, as the server writes them.
const (
	policyFixture = "../../../internal/monitor/testdata/queue-policy.json"
	purgedFixture = "../../../internal/monitor/testdata/purged.json"
)

func TestQueuePolicyMatchesTheFixture(t *testing.T) {
	checkFixture[QueuePolicy](t, policyFixture)
}

func TestPurgedMatchesTheFixture(t *testing.T) {
	checkFixture[Purged](t, purgedFixture)
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestUpdateQueue(t *testing.T) {
	srv, got := record(t, http.StatusOK, readFile(t, policyFixture))

	paused, maxBytes := true, 0
	p, err := New(srv.URL, "s3cret", time.Second).UpdateQueue(context.Background(), "b-team", "/orders/eu",
		QueueChange{Paused: &paused, MaxPendingBytes: &maxBytes})
	if err != nil {
		t.Fatal(err)
	}
	if want := (QueuePolicy{Paused: true, MaxPendingBytes: 65536, ResumePendingBytes: 49152}); p != want {
		t.Errorf("policy %+v, want %+v", p, want)
	}

	r := <-got
	if q := r.query; q.Get("group") != "b-team" || q.Get("destination") != "/orders/eu" {
		t.Errorf("query %v, want group b-team and destination /orders/eu", q)
	}
	if r.method != http.MethodPatch || r.path != "/monitor/queues" || r.auth != "Bearer s3cret" ||
		r.contentType != "application/json" {
		t.Errorf("request %s %s with %q and %q, want a JSON PATCH of /monitor/queues with the token",
			r.method, r.path, r.auth, r.contentType)
	}
	// Only the fields named are sent; a zero value is still named.
	if string(r.body) != `{"paused":true,"maxPendingBytes":0}` {
		t.Errorf("the body is %s", r.body)
	}
}

func TestQueueChangeEmpty(t *testing.T) {
	if !(QueueChange{}).Empty() {
		t.Error("the zero change is not empty")
	}
	resume := 5
	if (QueueChange{ResumePendingBytes: &resume}).Empty() {
		t.Error("a change of the resume is empty")
	}
}

func TestResetQueue(t *testing.T) {
	srv, got := record(t, http.StatusOK, readFile(t, policyFixture))

	if _, err := New(srv.URL, "", time.Second).ResetQueue(context.Background(), "", "/orders"); err != nil {
		t.Fatal(err)
	}
	r := <-got
	if r.method != http.MethodDelete || r.path != "/monitor/queues" || len(r.body) != 0 {
		t.Errorf("request %s %s with %q, want a DELETE of /monitor/queues with no body", r.method, r.path, r.body)
	}
	// No group is the default group, which the server fills in.
	if r.query.Has("group") || r.query.Get("destination") != "/orders" {
		t.Errorf("query %v, want only the destination", r.query)
	}
}

func TestPurgeQueue(t *testing.T) {
	srv, got := record(t, http.StatusOK, readFile(t, purgedFixture))

	p, err := New(srv.URL, "", time.Second).PurgeQueue(context.Background(), "", "/orders")
	if err != nil {
		t.Fatal(err)
	}
	if want := (Purged{Messages: 12, Bytes: 4096}); p != want {
		t.Errorf("purged %+v, want %+v", p, want)
	}
	if r := <-got; r.method != http.MethodPost || r.path != "/monitor/queues/purge" {
		t.Errorf("request %s %s, want POST /monitor/queues/purge", r.method, r.path)
	}
}

func TestQueueChangesCheckTheirArguments(t *testing.T) {
	srv, got := record(t, http.StatusOK, "{}")
	c := New(srv.URL, "", time.Second)
	ctx := context.Background()
	paused := true

	if _, err := c.UpdateQueue(ctx, "", "/orders", QueueChange{}); !errors.Is(err, ErrNoChange) {
		t.Errorf("an empty change: %v, want ErrNoChange", err)
	}
	if _, err := c.UpdateQueue(ctx, "", "", QueueChange{Paused: &paused}); !errors.Is(err, ErrNoDestination) {
		t.Errorf("no destination: %v, want ErrNoDestination", err)
	}
	if _, err := c.ResetQueue(ctx, "not a group!", "/orders"); !errors.Is(err, ErrInvalidGroup) {
		t.Errorf("an invalid group: %v, want ErrInvalidGroup", err)
	}
	if _, err := c.PurgeQueue(ctx, "", ""); !errors.Is(err, ErrNoDestination) {
		t.Errorf("a purge with no destination: %v, want ErrNoDestination", err)
	}
	select {
	case r := <-got:
		t.Errorf("a request reached the server: %+v", r)
	default:
	}
}

func TestPurgeQueueReportsNoQueue(t *testing.T) {
	srv, _ := record(t, http.StatusNotFound, `{"error":"the destination has no subscribers, so no queue"}`)

	_, err := New(srv.URL, "", time.Second).PurgeQueue(context.Background(), "", "/orders")
	var se *StatusError
	if !errors.As(err, &se) || se.Code != http.StatusNotFound || se.Reason != "the destination has no subscribers, so no queue" {
		t.Errorf("error %v, want 404 with the server's reason", err)
	}
}
