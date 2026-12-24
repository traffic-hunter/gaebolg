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
	"bufio"
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/transport"
)

// errTooManyFiles is what Accept returns when the process may not open another file.
var errTooManyFiles = &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", syscall.EMFILE)}

// scriptedListener answers each Accept with the next of its results, a net.Conn or an
// error, and then blocks until it is closed.
type scriptedListener struct {
	results []any
	calls   []time.Time // when each Accept was called

	closed    chan struct{}
	closeOnce sync.Once
}

func newScriptedListener(results ...any) *scriptedListener {
	return &scriptedListener{results: results, closed: make(chan struct{})}
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}

	l.calls = append(l.calls, time.Now())
	if len(l.results) == 0 {
		<-l.closed
		return nil, net.ErrClosed
	}
	result := l.results[0]
	l.results = l.results[1:]
	if err, ok := result.(error); ok {
		return nil, err
	}
	return result.(net.Conn), nil
}

func (l *scriptedListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *scriptedListener) Addr() net.Addr {
	return &net.TCPAddr{}
}

func TestServeGoesOnAfterTemporaryErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, accepted := net.Pipe()
		defer client.Close()

		var results []any
		for range 10 {
			results = append(results, errTooManyFiles)
		}
		results = append(results, accepted, errTooManyFiles)
		ln := newScriptedListener(results...)

		var logged lockedBuffer
		srv := transport.NewServer(echoHandler{}, transport.Options{
			Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		})
		served := make(chan error, 1)
		go func() { served <- srv.Serve(ln) }()

		// The connection accepted after the errors is served.
		client.SetDeadline(time.Now().Add(time.Minute))
		if _, err := client.Write([]byte("hello\n")); err != nil {
			t.Fatal(err)
		}
		if got, err := bufio.NewReader(client).ReadString('\n'); err != nil || got != "hello\n" {
			t.Fatalf("got %q, %v, want %q", got, err, "hello\n")
		}

		time.Sleep(time.Minute)
		synctest.Wait()

		var waits []time.Duration
		for i := 1; i < len(ln.calls); i++ {
			waits = append(waits, ln.calls[i].Sub(ln.calls[i-1]))
		}
		const ms = time.Millisecond
		want := []time.Duration{
			5 * ms, 10 * ms, 20 * ms, 40 * ms, 80 * ms, 160 * ms, 320 * ms, 640 * ms, time.Second, time.Second,
			0,      // after the connection
			5 * ms, // the wait starts over
		}
		if !slices.Equal(waits, want) {
			t.Errorf("waited %v between the calls of Accept, want %v", waits, want)
		}
		if got := strings.Count(logged.String(), "too many open files"); got != 11 {
			t.Errorf("logged the error %d times, want 11", got)
		}

		shutdown(t, srv)
		if err := <-served; !errors.Is(err, net.ErrClosed) {
			t.Errorf("Serve returned %v, want net.ErrClosed", err)
		}
	})
}

func TestServeReturnsAPermanentError(t *testing.T) {
	broken := errors.New("broken")

	srv := transport.NewServer(echoHandler{}, transport.Options{})
	if err := srv.Serve(newScriptedListener(broken)); !errors.Is(err, broken) {
		t.Fatalf("Serve returned %v, want %v", err, broken)
	}
}

func TestShutdownDoesNotWaitForTheNextAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var results []any
		for range 10 {
			results = append(results, errTooManyFiles)
		}
		srv := transport.NewServer(echoHandler{}, transport.Options{Logger: slog.New(slog.DiscardHandler)})
		served := make(chan error, 1)
		go func() { served <- srv.Serve(newScriptedListener(results...)) }()

		time.Sleep(1500 * time.Millisecond) // Serve is in a wait of one second.
		synctest.Wait()

		start := time.Now()
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-served; !errors.Is(err, net.ErrClosed) {
			t.Errorf("Serve returned %v, want net.ErrClosed", err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("Serve returned %v after Shutdown, want at once", waited)
		}
	})
}
