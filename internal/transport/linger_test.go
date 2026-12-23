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
	"io"
	"net"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// lastWordHandler reads a four-byte request, answers it with its last word, and closes the
// connection without reading anything after the request, as a protocol does when it
// rejects a request. It reports when the connection is done.
type lastWordHandler struct {
	done chan time.Time
}

func (h lastWordHandler) Serve(ctx context.Context, c *transport.Conn) error {
	if _, err := io.ReadFull(c, make([]byte, 4)); err != nil {
		return err
	}
	if err := c.Send([]byte("rejected")); err != nil {
		return err
	}
	c.CloseAfterFlush()
	<-c.Done()
	h.done <- time.Now()
	return nil
}

// sendAndWait starts a server of h, and returns a connection to it that has sent a request
// followed by 64 KiB the server never reads, once the server has had time to answer it.
func sendAndWait(t *testing.T, h transport.Handler, opts transport.Options) net.Conn {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go transport.NewServer(h, opts).Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if _, err := conn.Write(append([]byte("ping"), make([]byte, 64<<10)...)); err != nil {
		t.Fatal(err)
	}
	// Let the server answer and close before the client reads anything.
	time.Sleep(200 * time.Millisecond)
	return conn
}

func TestLastWordSurvivesUnreadInput(t *testing.T) {
	h := lastWordHandler{done: make(chan time.Time, 1)}
	conn := sendAndWait(t, h, transport.Options{})

	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "rejected" {
		t.Fatalf("read %q, %v; want %q and the end of the stream", got, err, "rejected")
	}

	// The server waits for the client to close its side before it closes the connection.
	conn.Close()
	select {
	case <-h.done:
	case <-time.After(time.Second):
		t.Fatal("the server did not close the connection after the client did")
	}
}

func TestLingerEndsWhenTheClientStaysOpen(t *testing.T) {
	const linger = 500 * time.Millisecond
	h := lastWordHandler{done: make(chan time.Time, 1)}
	start := time.Now()
	conn := sendAndWait(t, h, transport.Options{LingerTimeout: linger})
	if got, err := io.ReadAll(conn); err != nil || string(got) != "rejected" {
		t.Fatalf("read %q, %v; want %q and the end of the stream", got, err, "rejected")
	}

	// The client neither closes nor stops sending: the server closes anyway.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := conn.Write([]byte("more")); err != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	select {
	case at := <-h.done:
		if waited := at.Sub(start); waited < linger {
			t.Fatalf("the server closed after %v, before the linger timeout of %v", waited, linger)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the server kept a client that stays open past the linger timeout")
	}
}
