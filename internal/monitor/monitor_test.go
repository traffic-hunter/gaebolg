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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

// fakeSource answers with fixed values and records the group it was asked for. Its
// settings change as UpdateSettings is told, unless refuse is set, and it holds the policy
// of one destination, which changes unless refuseQueue is set.
type fakeSource struct {
	snapshot Snapshot
	queues   []Queue
	asked    string

	settings Settings
	refuse   error  // what UpdateSettings returns instead of changing the settings
	updates  int    // calls of UpdateSettings
	from     string // the address the last change came from

	policy      QueuePolicy
	purged      Purged
	refuseQueue error // what the queue methods return instead of changing anything
	queueCalls  int   // calls of the queue methods
	resets      int
	group       string // the group and destination of the last queue call
	destination string
}

func (f *fakeSource) Snapshot() Snapshot { return f.snapshot }

func (f *fakeSource) Settings() Settings { return f.settings }

func (f *fakeSource) UpdateSettings(change func(*Settings), from string) (Settings, error) {
	f.updates++
	f.from = from
	next := f.settings
	change(&next)
	if f.refuse != nil {
		return f.settings, f.refuse
	}
	f.settings = next
	return next, nil
}

func (f *fakeSource) queueCall(group, destination, from string) {
	f.queueCalls++
	f.group, f.destination, f.from = group, destination, from
}

func (f *fakeSource) UpdateQueue(group, destination string, change func(*QueuePolicy), from string) (QueuePolicy, error) {
	f.queueCall(group, destination, from)
	next := f.policy
	change(&next)
	if f.refuseQueue != nil {
		return f.policy, f.refuseQueue
	}
	f.policy = next
	return next, nil
}

func (f *fakeSource) ResetQueue(group, destination, from string) (QueuePolicy, error) {
	f.queueCall(group, destination, from)
	if f.refuseQueue != nil {
		return QueuePolicy{}, f.refuseQueue
	}
	f.resets++
	f.policy = QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75}
	return f.policy, nil
}

func (f *fakeSource) PurgeQueue(group, destination, from string) (Purged, error) {
	f.queueCall(group, destination, from)
	if f.refuseQueue != nil {
		return Purged{}, f.refuseQueue
	}
	return f.purged, nil
}

func (f *fakeSource) Queues(group string) ([]Queue, error) {
	f.asked = group
	if group == "bad!" {
		return nil, errors.New("invalid group")
	}
	return f.queues, nil
}

func newFake() *fakeSource {
	started := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	return &fakeSource{
		snapshot: Snapshot{
			Server:      Server{Version: "v0.1.0", StartedAt: started, Timestamp: started.Add(time.Minute), UptimeMillis: 60000},
			Connections: Connections{Current: 2, Accepted: 5, Closed: 3, Sessions: 2, Subscriptions: 4},
			Stomp:       Stomp{ErrorsSent: map[string]uint64{"2000": 1}},
			Queues:      []Queue{{Group: "default", Destination: "/orders", Subscribers: 2}},
		},
		queues: []Queue{{Group: "default", Destination: "/orders", Subscribers: 2, Messages: 1, PendingBytes: 4}},
		settings: Settings{
			Log: LogSettings{Level: slog.LevelInfo},
			Stomp: StompSettings{MaxFrameSize: 1 << 20, ConnectTimeout: Duration(10 * time.Second),
				HeartbeatSend: Duration(time.Second), HeartbeatReceive: Duration(time.Second), MaxSubscriptions: 1000},
		},
		policy: QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75},
		purged: Purged{Messages: 2, Bytes: 5},
	}
}

// get sends a GET for path with the given Authorization header, if any.
func get(t *testing.T, h http.Handler, path, auth string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, path, nil)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()

	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type %q, want application/json", ct)
	}
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decoding %q: %v", rec.Body, err)
	}
	return v
}

func TestHealth(t *testing.T) {
	rec := get(t, NewHandler(newFake(), ""), "/monitor/health", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200", rec.Code)
	}
	if got := decode[map[string]string](t, rec); got["status"] != "up" {
		t.Errorf("body %v, want status up", got)
	}
}

func TestSnapshot(t *testing.T) {
	src := newFake()
	rec := get(t, NewHandler(src, ""), "/monitor/snapshot", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200", rec.Code)
	}
	if got := decode[Snapshot](t, rec); !reflect.DeepEqual(got, src.snapshot) {
		t.Errorf("got  %+v\nwant %+v", got, src.snapshot)
	}
	// The field names are what a client reads.
	for _, name := range []string{`"server"`, `"startedAt"`, `"uptimeMillis"`, `"runtime"`, `"connections"`,
		`"sendQueues"`, `"dispatch"`, `"stomp"`, `"errorsSent"`, `"queues"`, `"pendingBytes"`} {
		if !strings.Contains(rec.Body.String(), name) {
			t.Errorf("the snapshot has no %s field: %s", name, rec.Body)
		}
	}
}

func TestQueues(t *testing.T) {
	src := newFake()
	h := NewHandler(src, "")

	rec := get(t, h, "/monitor/queues", "")
	if rec.Code != http.StatusOK || src.asked != "" {
		t.Fatalf("status %d, group %q; want 200 and every group", rec.Code, src.asked)
	}
	if got := decode[[]Queue](t, rec); !reflect.DeepEqual(got, src.queues) {
		t.Errorf("got %+v, want %+v", got, src.queues)
	}

	get(t, h, "/monitor/queues?group=b-team", "")
	if src.asked != "b-team" {
		t.Errorf("asked for group %q, want b-team", src.asked)
	}

	rec = get(t, h, "/monitor/queues?group=bad!", "")
	if rec.Code != http.StatusBadRequest {
		t.Errorf("an invalid group: status %d, want 400", rec.Code)
	}
	if got := decode[map[string]string](t, rec); got["error"] == "" {
		t.Errorf("an invalid group: body %v, want an error", got)
	}

	src.queues = nil
	if rec := get(t, h, "/monitor/queues", ""); strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Errorf("no queues: body %q, want []", rec.Body)
	}
}

func TestNotFoundAndWrongMethod(t *testing.T) {
	h := NewHandler(newFake(), "")
	if rec := get(t, h, "/monitor/nothing", ""); rec.Code != http.StatusNotFound {
		t.Errorf("an unknown path: status %d, want 404", rec.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "/monitor/snapshot", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: status %d, want 405", rec.Code)
	}
}

func TestToken(t *testing.T) {
	h := NewHandler(newFake(), "s3cret")

	for _, auth := range []string{"", "Bearer wrong", "Bearer s3cret ", "bearer s3cret", "s3cret"} {
		for _, path := range []string{"/monitor/health", "/monitor/snapshot", "/monitor/queues", "/monitor/settings"} {
			rec := get(t, h, path, auth)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s with %q: status %d, want 401", path, auth, rec.Code)
			}
			if rec.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Errorf("%s with %q: no WWW-Authenticate: Bearer", path, auth)
			}
		}
	}
	if rec := get(t, h, "/monitor/snapshot", "Bearer s3cret"); rec.Code != http.StatusOK {
		t.Errorf("the right token: status %d, want 200", rec.Code)
	}

	src := newFake()
	h = NewHandler(src, "s3cret")
	if rec := patch(t, h, `{"stomp":{"maxSubscriptions":5}}`, "Bearer wrong"); rec.Code != http.StatusUnauthorized {
		t.Errorf("PATCH with the wrong token: status %d, want 401", rec.Code)
	}
	if src.updates != 0 {
		t.Errorf("PATCH with the wrong token called UpdateSettings %d times", src.updates)
	}
}

func TestReadRuntime(t *testing.T) {
	r := ReadRuntime()
	if r.Goroutines < 1 || r.GOMAXPROCS < 1 || r.NumCPU < 1 || r.HeapAlloc == 0 || r.HeapSys == 0 {
		t.Errorf("ReadRuntime = %+v, want every count set", r)
	}
}

// The command-line tool decodes the snapshot and the settings into its own types and
// checks them against the same fixtures, so a change to the JSON here must change the
// fixture, and then the tool.
func TestSnapshotMatchesTheFixture(t *testing.T) {
	checkFixture[Snapshot](t, "testdata/snapshot.json")
}

func TestSettingsMatchTheFixture(t *testing.T) {
	checkFixture[Settings](t, "testdata/settings.json")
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
