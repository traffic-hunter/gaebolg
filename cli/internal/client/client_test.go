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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The fixtures are a snapshot and the settings as the server writes them. The server's own
// tests check that they match what the server sends, so the two sides cannot drift apart
// unnoticed.
const (
	fixture         = "../../../internal/monitor/testdata/snapshot.json"
	settingsFixture = "../../../internal/monitor/testdata/settings.json"
)

func readFixture(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// checkFixture checks that T and the JSON in the file at path have the same keys.
func checkFixture[T any](t *testing.T, path string) {
	t.Helper()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// Every key of the fixture must have a field here...
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var v T
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("decode the fixture: %v", err)
	}

	// ...and every field here must have a key in the fixture.
	again, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var got, want any
	if err := json.Unmarshal(again, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%T does not match the fixture:\n got %s\nwant %s", v, again, raw)
	}
}

// serve starts a server that answers every request with status and body, and records
// the last request.
func serve(t *testing.T, status int, body string) (*httptest.Server, *atomic.Pointer[http.Request]) {
	t.Helper()
	var last atomic.Pointer[http.Request]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		last.Store(r)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, &last
}

func TestSnapshotMatchesTheFixture(t *testing.T) {
	checkFixture[Snapshot](t, fixture)
}

func TestSettingsMatchTheFixture(t *testing.T) {
	checkFixture[Settings](t, settingsFixture)
}

func TestSnapshot(t *testing.T) {
	srv, last := serve(t, http.StatusOK, string(readFixture(t)))

	s, err := New(srv.URL, "", time.Second).Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r := last.Load()
	if r.Method != http.MethodGet || r.URL.Path != "/monitor/snapshot" {
		t.Errorf("request %s %s, want GET /monitor/snapshot", r.Method, r.URL.Path)
	}
	if auth := r.Header.Get("Authorization"); auth != "" {
		t.Errorf("Authorization %q without a token", auth)
	}
	if s.Server.Version != "v0.3.0" || s.Dispatch.Received != 100 || len(s.Queues) != 2 {
		t.Errorf("snapshot %+v does not hold the fixture", s)
	}
	if want := time.Date(2026, 12, 20, 9, 1, 0, 0, time.UTC); !s.Server.Timestamp.Equal(want) {
		t.Errorf("timestamp %v, want %v", s.Server.Timestamp, want)
	}
}

func TestToken(t *testing.T) {
	srv, last := serve(t, http.StatusOK, "{}")

	if _, err := New(srv.URL, "s3cret", time.Second).Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if auth := last.Load().Header.Get("Authorization"); auth != "Bearer s3cret" {
		t.Errorf("Authorization %q, want %q", auth, "Bearer s3cret")
	}
}

func TestQueues(t *testing.T) {
	tests := []struct {
		name, group, query string
	}{
		{"every group", "", ""},
		{"one group", "team-a", "group=team-a"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, last := serve(t, http.StatusOK, `[{"group":"team-a","destination":"/prices","messages":9,"full":true}]`)

			queues, err := New(srv.URL, "", time.Second).Queues(context.Background(), tc.group)
			if err != nil {
				t.Fatal(err)
			}
			r := last.Load()
			if r.URL.Path != "/monitor/queues" || r.URL.RawQuery != tc.query {
				t.Errorf("request %s?%s, want /monitor/queues?%s", r.URL.Path, r.URL.RawQuery, tc.query)
			}
			want := []Queue{{Group: "team-a", Destination: "/prices", Messages: 9, Full: true}}
			if !reflect.DeepEqual(queues, want) {
				t.Errorf("queues %+v, want %+v", queues, want)
			}
		})
	}
}

func TestQueuesRefusesABadGroup(t *testing.T) {
	srv, last := serve(t, http.StatusOK, "[]")

	_, err := New(srv.URL, "", time.Second).Queues(context.Background(), "team a")
	if !errors.Is(err, ErrInvalidGroup) {
		t.Errorf("error %v, want ErrInvalidGroup", err)
	}
	if last.Load() != nil {
		t.Error("a bad group reached the server")
	}
}

func TestValidGroup(t *testing.T) {
	for _, g := range []string{"default", "team-a", "a_b", strings.Repeat("x", 64)} {
		if !ValidGroup(g) {
			t.Errorf("ValidGroup(%q) = false", g)
		}
	}
	for _, g := range []string{"", "team a", "a/b", strings.Repeat("x", 65)} {
		if ValidGroup(g) {
			t.Errorf("ValidGroup(%q) = true", g)
		}
	}
}

func TestStatusError(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"with the server's reason", http.StatusUnauthorized, `{"error":"a valid bearer token is required"}`,
			"monitor answered 401 Unauthorized: a valid bearer token is required"},
		{"without a reason", http.StatusNotFound, "404 page not found\n", "monitor answered 404 Not Found"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := serve(t, tc.status, tc.body)

			_, err := New(srv.URL, "", time.Second).Snapshot(context.Background())
			var se *StatusError
			if !errors.As(err, &se) {
				t.Fatalf("error %v, want a *StatusError", err)
			}
			if se.Code != tc.status {
				t.Errorf("code %d, want %d", se.Code, tc.status)
			}
			if err.Error() != tc.want {
				t.Errorf("error %q, want %q", err, tc.want)
			}
		})
	}
}

func TestBadBody(t *testing.T) {
	srv, _ := serve(t, http.StatusOK, "not json")

	if _, err := New(srv.URL, "", time.Second).Snapshot(context.Background()); err == nil {
		t.Error("no error for a body that is not JSON")
	}
}

func TestTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	start := time.Now()
	if _, err := New(srv.URL, "", 50*time.Millisecond).Snapshot(context.Background()); err == nil {
		t.Error("no error from a server that does not answer")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("gave up after %v", elapsed)
	}
}

func TestAddress(t *testing.T) {
	tests := []struct{ addr, want string }{
		{"127.0.0.1:7777", "http://127.0.0.1:7777"},
		{"http://127.0.0.1:7777", "http://127.0.0.1:7777"},
		{"https://monitor.example:443/", "https://monitor.example:443"},
	}
	for _, tc := range tests {
		if got := New(tc.addr, "", time.Second).base; got != tc.want {
			t.Errorf("New(%q).base = %q, want %q", tc.addr, got, tc.want)
		}
	}
}
