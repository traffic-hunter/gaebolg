package transport_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// floodHandler queues 16 KiB chunks until TrySend stays refused,
// then waits for the connection to become writable again.
type floodHandler struct {
	refused  chan int
	drained  chan struct{}
	writable chan bool
}

func (h floodHandler) Serve(ctx context.Context, c *transport.Conn) error {
	chunk := make([]byte, 16<<10)
	sent := 0
	// A refusal that clears by itself only means the write goroutine was behind.
	// Keep going until TrySend stays refused, which needs a peer that is not reading.
	lastAccepted := time.Now()
	for time.Since(lastAccepted) < 200*time.Millisecond {
		if c.TrySend(chunk) {
			sent++
			lastAccepted = time.Now()
		} else {
			time.Sleep(time.Millisecond)
		}
	}
	h.refused <- sent

	<-h.drained
	deadline := time.Now().Add(5 * time.Second)
	for !c.Writable() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	h.writable <- c.Writable()
	return nil
}

func TestTrySendRefusesWhenPeerDoesNotRead(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	h := floodHandler{
		refused:  make(chan int),
		drained:  make(chan struct{}),
		writable: make(chan bool),
	}
	go transport.NewServer(h, transport.Options{}).Serve(ln)

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	sent := <-h.refused
	t.Logf("TrySend refused after %d chunks of 16 KiB", sent)

	go io.Copy(io.Discard, conn)
	close(h.drained)

	if !<-h.writable {
		t.Fatal("conn did not become writable after the peer started reading")
	}
}
