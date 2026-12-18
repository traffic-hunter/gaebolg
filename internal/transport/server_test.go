package transport_test

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

type echoHandler struct{}

func (echoHandler) Serve(ctx context.Context, c *transport.Conn) error {
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if err := c.Send([]byte(line)); err != nil {
			return err
		}
	}
}

func TestEcho(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srv := transport.NewServer(echoHandler{}, transport.Options{})
	go srv.Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	got, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if got != "hello\n" {
		t.Fatalf("got %q, want %q", got, "hello\n")
	}
}

// panicHandler echoes lines and panics on the line "panic".
type panicHandler struct{}

func (panicHandler) Serve(ctx context.Context, c *transport.Conn) error {
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "panic\n" {
			panic("boom")
		}
		if err := c.Send([]byte(line)); err != nil {
			return err
		}
	}
}

// lockedBuffer is a bytes.Buffer that the log package and the test can share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestHandlerPanicClosesOnlyThatConnection(t *testing.T) {
	var logged lockedBuffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	srv := transport.NewServer(panicHandler{}, transport.Options{})
	go srv.Serve(ln)

	bad, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	good, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()

	// The panicking connection is closed.
	if _, err := bad.Write([]byte("panic\n")); err != nil {
		t.Fatal(err)
	}
	bad.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := bad.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("read on the panicking connection returned %v, want io.EOF", err)
	}

	// The other connection and the server keep working.
	if _, err := good.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	good.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := bufio.NewReader(good).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if got != "hello\n" {
		t.Fatalf("got %q, want %q", got, "hello\n")
	}

	if !strings.Contains(logged.String(), "boom") {
		t.Fatalf("the panic was not logged; log output: %q", logged.String())
	}

	// The panicking goroutine was counted out, so Shutdown does not wait for it.
	shutdown(t, srv)
}
