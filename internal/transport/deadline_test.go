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

package transport_test

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// deadlineHandler reads once with a deadline, takes the deadline away, and reads again.
type deadlineHandler struct {
	wait   time.Duration
	first  chan error
	second chan string
}

func (h deadlineHandler) Serve(ctx context.Context, c *transport.Conn) error {
	buf := make([]byte, 16)

	if err := c.SetReadDeadline(time.Now().Add(h.wait)); err != nil {
		return err
	}
	_, err := c.Read(buf)
	h.first <- err

	if err := c.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	n, err := c.Read(buf)
	if err != nil {
		return err
	}
	h.second <- string(buf[:n])
	return nil
}

func TestReadDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := deadlineHandler{
		wait:   50 * time.Millisecond,
		first:  make(chan error, 1),
		second: make(chan string, 1),
	}
	srv := transport.NewServer(h, transport.Options{})
	go srv.Serve(ln)
	t.Cleanup(func() { shutdown(t, srv) })

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// The client sends nothing, so the first Read can only end at the deadline.
	start := time.Now()
	select {
	case err := <-h.first:
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Read returned %v, want an error that wraps os.ErrDeadlineExceeded", err)
		}
		if waited := time.Since(start); waited < h.wait {
			t.Errorf("Read returned after %v, before the deadline of %v", waited, h.wait)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return at the deadline")
	}

	// Without a deadline the second Read waits well past the first one's limit.
	time.Sleep(3 * h.wait)
	if _, err := conn.Write([]byte("late")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-h.second:
		if got != "late" {
			t.Errorf("Read got %q, want %q", got, "late")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return after the deadline was taken away")
	}
}
