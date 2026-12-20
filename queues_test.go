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

package gaebolg

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// holder is a Subscriber that holds the first message it is given until the test ends,
// so the messages after it wait in the queue.
type holder struct {
	entered chan struct{}
	release chan struct{}
}

func subscribeHolder(t *testing.T, srv *Server, group, destination string) {
	t.Helper()

	h := &holder{entered: make(chan struct{}, 1), release: make(chan struct{})}
	if _, err := srv.gateway.Subscribe(group, destination, h); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { close(h.release) })

	if err := srv.gateway.Dispatch(dispatch.Message{Group: group, Destination: destination}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.entered:
	case <-time.After(time.Second):
		t.Fatal("Deliver was not called")
	}
}

func (h *holder) Deliver(dispatch.Message) bool {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return true
}

func updateQueue(t *testing.T, srv *Server, destination string, change func(*QueuePolicy)) QueuePolicy {
	t.Helper()

	p, err := srv.UpdateQueue("", destination, change)
	if err != nil {
		t.Fatalf("UpdateQueue(%q) returned %v", destination, err)
	}
	return p
}

func TestUpdateQueue(t *testing.T) {
	srv := newServer(t, Config{MaxPendingBytes: 100})

	got := updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.Paused = true })
	if want := (QueuePolicy{Paused: true, MaxPendingBytes: 100, ResumePendingBytes: 75}); got != want {
		t.Errorf("UpdateQueue = %+v, want %+v", got, want)
	}
	if err := srv.gateway.Dispatch(dispatch.Message{Destination: "/orders"}); !errors.Is(err, dispatch.ErrPaused) {
		t.Errorf("Dispatch to a paused destination = %v, want ErrPaused", err)
	}

	// The destination keeps its own policy when the settings change.
	if _, err := srv.UpdateSettings(func(s *Settings) { s.MaxPendingBytes = 200 }); err != nil {
		t.Fatal(err)
	}
	got = updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.Paused = false })
	if want := (QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75}); got != want {
		t.Errorf("UpdateQueue after new settings = %+v, want %+v", got, want)
	}
}

func TestResumeFollowsANewQueuePolicyLimit(t *testing.T) {
	srv := newServer(t, Config{})

	got := updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.MaxPendingBytes, p.ResumePendingBytes = 100, 50 })
	if want := (QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 50}); got != want {
		t.Errorf("UpdateQueue = %+v, want %+v", got, want)
	}
	// A new limit with the resume left as it was takes the default resume.
	got = updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.MaxPendingBytes = 200 })
	if want := (QueuePolicy{MaxPendingBytes: 200, ResumePendingBytes: 150}); got != want {
		t.Errorf("UpdateQueue with a new limit = %+v, want %+v", got, want)
	}
	// Without a limit there is nothing to resume at.
	got = updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.MaxPendingBytes = 0 })
	if got != (QueuePolicy{}) {
		t.Errorf("UpdateQueue with no limit = %+v, want none", got)
	}
}

func TestUpdateQueueRefusesBadPolicies(t *testing.T) {
	srv := newServer(t, Config{MaxPendingBytes: 100})

	cases := []struct {
		name   string
		change func(*QueuePolicy)
		want   string
	}{
		{"negative limit", func(p *QueuePolicy) { p.MaxPendingBytes = -1 }, "MaxPendingBytes is -1"},
		{"negative resume", func(p *QueuePolicy) { p.ResumePendingBytes = -1 }, "ResumePendingBytes is -1"},
		{"resume at the limit", func(p *QueuePolicy) { p.ResumePendingBytes = 100 }, "below MaxPendingBytes"},
		{"resume without a limit", func(p *QueuePolicy) { p.MaxPendingBytes, p.ResumePendingBytes = 0, 5 },
			"MaxPendingBytes is not"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := srv.UpdateQueue("", "/orders", func(p *QueuePolicy) {
				p.Paused = true
				tc.change(p)
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("UpdateQueue = %v, want an error that says %q", err, tc.want)
			}
			if want := (QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75}); got != want {
				t.Errorf("UpdateQueue returned %+v, want the policy in effect, %+v", got, want)
			}
			if err := srv.gateway.Dispatch(dispatch.Message{Destination: "/orders"}); err != nil {
				t.Errorf("Dispatch after a refused update = %v, want no change", err)
			}
		})
	}

	for _, route := range [][2]string{{"not a group!", "/orders"}, {"", "no slash"}} {
		if _, err := srv.UpdateQueue(route[0], route[1], func(*QueuePolicy) {}); err == nil {
			t.Errorf("UpdateQueue(%q, %q): got no error", route[0], route[1])
		}
		if _, err := srv.ResetQueue(route[0], route[1]); err == nil {
			t.Errorf("ResetQueue(%q, %q): got no error", route[0], route[1])
		}
		if _, _, err := srv.PurgeQueue(route[0], route[1]); err == nil || errors.Is(err, ErrNoQueue) {
			t.Errorf("PurgeQueue(%q, %q) = %v, want an error other than ErrNoQueue", route[0], route[1], err)
		}
	}
}

func TestResetQueue(t *testing.T) {
	srv := newServer(t, Config{MaxPendingBytes: 100})
	updateQueue(t, srv, "/orders", func(p *QueuePolicy) {
		p.Paused = true
		p.MaxPendingBytes = 10
	})

	got, err := srv.ResetQueue("", "/orders")
	if err != nil {
		t.Fatal(err)
	}
	if want := (QueuePolicy{MaxPendingBytes: 100, ResumePendingBytes: 75}); got != want {
		t.Errorf("ResetQueue = %+v, want the settings, %+v", got, want)
	}
	if err := srv.gateway.Dispatch(dispatch.Message{Destination: "/orders"}); err != nil {
		t.Errorf("Dispatch after reset = %v, want none", err)
	}
}

func TestPurgeQueue(t *testing.T) {
	srv := newServer(t, Config{})
	if _, _, err := srv.PurgeQueue("", "/orders"); !errors.Is(err, ErrNoQueue) {
		t.Errorf("PurgeQueue without subscribers = %v, want ErrNoQueue", err)
	}

	subscribeHolder(t, srv, "", "/orders")
	for _, body := range []string{"abc", "de"} {
		if err := srv.gateway.Dispatch(dispatch.Message{Destination: "/orders", Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}
	if messages, bytes, err := srv.PurgeQueue("", "/orders"); err != nil || messages != 2 || bytes != 5 {
		t.Errorf("PurgeQueue = %d, %d, %v; want 2 messages of 5 bytes", messages, bytes, err)
	}
}

func TestQueueChangesAreLogged(t *testing.T) {
	var logged strings.Builder
	srv := newServer(t, Config{Logger: slog.New(slog.NewTextHandler(&logged, nil))})

	updateQueue(t, srv, "/orders", func(p *QueuePolicy) { p.Paused = true })
	line := logged.String()
	if !strings.Contains(line, "level=WARN") || !strings.Contains(line, `msg="queue changed"`) ||
		!strings.Contains(line, "group=default destination=/orders") ||
		!strings.Contains(line, `Paused="false -> true"`) || strings.Contains(line, "MaxPendingBytes") {
		t.Errorf("the log is\n%s\nwant a warning for default /orders that names only Paused", line)
	}

	// A change that changes nothing logs nothing.
	logged.Reset()
	updateQueue(t, srv, "/orders", func(*QueuePolicy) {})
	if logged.Len() != 0 {
		t.Errorf("an update with no change logged\n%s", logged.String())
	}

	if _, err := srv.ResetQueue("", "/orders"); err != nil {
		t.Fatal(err)
	}
	if line := logged.String(); !strings.Contains(line, `msg="queue reset"`) ||
		!strings.Contains(line, `Paused="true -> false"`) {
		t.Errorf("the log is\n%s\nwant a warning that the queue was reset", line)
	}

	logged.Reset()
	subscribeHolder(t, srv, "b-team", "/alerts")
	if err := srv.gateway.Dispatch(dispatch.Message{Group: "b-team", Destination: "/alerts", Body: []byte("abc")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := srv.PurgeQueue("b-team", "/alerts"); err != nil {
		t.Fatal(err)
	}
	if line := logged.String(); !strings.Contains(line, `msg="queue purged"`) ||
		!strings.Contains(line, "group=b-team destination=/alerts messages=1 bytes=3") {
		t.Errorf("the log is\n%s\nwant a warning that names what was purged", line)
	}
}
