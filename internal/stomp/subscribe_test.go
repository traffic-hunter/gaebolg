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

package stomp

import (
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// startGateway serves STOMP sessions on a Gateway of the test's, so the test can dispatch
// to the sessions and subscribe to them itself.
func startGateway(t *testing.T, opts Options, gopts dispatch.Options) (string, *dispatch.Gateway) {
	t.Helper()

	g := dispatch.NewGateway(gopts)
	opts.Gateway = g
	return startServer(t, opts), g
}

// expectReceipt reads a RECEIPT frame for id.
func (c *client) expectReceipt(id string) Frame {
	c.t.Helper()

	f := c.read()
	if f.Command != Receipt {
		c.t.Fatalf("got %s %v %q, want RECEIPT", f.Command, f.Headers, f.Body)
	}
	checkHeader(c.t, f, HeaderReceiptID, id)
	return f
}

// subscribe sends a SUBSCRIBE frame with the given header lines and waits for its receipt.
func (c *client) subscribe(headers ...string) {
	c.t.Helper()

	c.write("SUBSCRIBE\n" + lines(headers) + "receipt:sub\n\n\x00")
	c.expectReceipt("sub")
}

// readMessage reads a MESSAGE frame.
func (c *client) readMessage() Frame {
	c.t.Helper()

	f := c.read()
	if f.Command != Message {
		c.t.Fatalf("got %s %v %q, want MESSAGE", f.Command, f.Headers, f.Body)
	}
	return f
}

func dispatchTo(t *testing.T, g *dispatch.Gateway, m dispatch.Message) {
	t.Helper()

	if err := g.Dispatch(m); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
}

func TestSubscribeGetsMessages(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:sub-1", "destination:/orders", "ack:client")

	dispatchTo(t, g, dispatch.Message{
		ID:          "m-1",
		Destination: "/orders",
		ContentType: "text/plain",
		Body:        []byte("hello"),
	})

	f := c.readMessage()
	checkHeader(t, f, HeaderDestination, "/orders")
	checkHeader(t, f, HeaderSubscription, "sub-1")
	checkHeader(t, f, HeaderMessageID, "m-1")
	checkHeader(t, f, HeaderContentType, "text/plain")
	checkHeader(t, f, HeaderContentLength, "5")
	checkNoHeader(t, f, HeaderGroup)
	if string(f.Body) != "hello" {
		t.Errorf("body is %q, want %q", f.Body, "hello")
	}
}

// STOMP 1.2 has a message carry an ack header only when its subscription asks for ACKs. The
// client sends its value back as the id of the ACK.
func TestMessageCarriesWhatToAcknowledge(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	for _, tc := range []struct {
		mode string // the ack header of SUBSCRIBE, or none
		want bool
	}{
		{"client", true},
		{"client-individual", true},
		{"auto", false},
		{"", false},
	} {
		t.Run("ack mode "+tc.mode, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			headers := []string{"id:sub-1", "destination:/orders"}
			if tc.mode != "" {
				headers = append(headers, "ack:"+tc.mode)
			}
			c.subscribe(headers...)

			dispatchTo(t, g, dispatch.Message{ID: "m-1", Destination: "/orders"})
			f := c.readMessage()
			if !tc.want {
				checkNoHeader(t, f, HeaderAck)
				return
			}
			checkHeader(t, f, HeaderAck, "m-1")

			id, _ := f.Header(HeaderAck)
			c.write("ACK\nid:" + id + "\nreceipt:r-1\n\n\x00")
			c.expectReceipt("r-1")
		})
	}
}

func TestMessageWithoutTypeOrBody(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:sub-1", "destination:/orders")

	dispatchTo(t, g, dispatch.Message{ID: "m-1", Destination: "/orders"})

	// content-length goes only with a body.
	f := c.readMessage()
	checkNoHeader(t, f, HeaderContentType)
	checkNoHeader(t, f, HeaderContentLength)
	if len(f.Body) != 0 {
		t.Errorf("body is %q, want none", f.Body)
	}
}

func TestMessageCarriesItsGroup(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:a", "destination:/orders", "group:teamA")
	c.subscribe("id:d", "destination:/orders", "group:default")

	dispatchTo(t, g, dispatch.Message{ID: "m-1", Group: "teamA", Destination: "/orders"})
	f := c.readMessage()
	checkHeader(t, f, HeaderSubscription, "a")
	checkHeader(t, f, HeaderGroup, "teamA")

	// The default group is left out.
	dispatchTo(t, g, dispatch.Message{ID: "m-2", Destination: "/orders"})
	f = c.readMessage()
	checkHeader(t, f, HeaderSubscription, "d")
	checkNoHeader(t, f, HeaderGroup)
}

func TestEverySubscriptionGetsTheMessage(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:a", "destination:/orders")
	c.subscribe("id:b", "destination:/orders")

	dispatchTo(t, g, dispatch.Message{ID: "m-1", Destination: "/orders"})

	// One message has one id, whichever subscription it reaches.
	for _, want := range []string{"a", "b"} {
		f := c.readMessage()
		checkHeader(t, f, HeaderSubscription, want)
		checkHeader(t, f, HeaderMessageID, "m-1")
	}
}

func TestUnsubscribeStopsMessages(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:a", "destination:/orders")
	c.subscribe("id:b", "destination:/orders")

	c.write("UNSUBSCRIBE\nid:a\nreceipt:unsub\n\n\x00")
	c.expectReceipt("unsub")

	// a came first, so a MESSAGE for a would be read before the one for b.
	dispatchTo(t, g, dispatch.Message{ID: "m-1", Destination: "/orders"})
	checkHeader(t, c.readMessage(), HeaderSubscription, "b")

	// The id is free again.
	c.subscribe("id:a", "destination:/payments")
}

func TestSubscribeIsRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})

	cases := []struct {
		name    string
		headers []string
		detail  string
	}{
		{"no id", []string{"destination:/orders"}, "Failed to subscribe destination = /orders"},
		{"no destination", []string{"id:sub-1"}, "Failed to subscribe destination = null"},
		{"invalid destination", []string{"id:sub-1", "destination:orders"}, "Invalid routing key: orders"},
		{"invalid group", []string{"id:sub-1", "destination:/orders", "group:team.a"}, "Invalid group name: team.a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write("SUBSCRIBE\n" + lines(tc.headers) + "\n\x00")
			c.expectError("3000 Invalid SUBSCRIBE", tc.detail)
		})
	}
}

func TestDuplicateSubscriptionIsRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:sub-1", "destination:/orders")

	c.write("SUBSCRIBE\nid:sub-1\ndestination:/payments\n\n\x00")
	c.expectError("3002 Duplicate subscription", "Subscription id sub-1 is already in use")
}

func TestTooManySubscriptionsAreRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{MaxSubscriptions: 2}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:a", "destination:/orders")
	c.subscribe("id:b", "destination:/orders")

	c.write("SUBSCRIBE\nid:c\ndestination:/orders\n\n\x00")
	c.expectError("3001 Too many subscriptions", "A client can hold at most 2 subscriptions")
}

func TestDefaultSubscriptionLimitIsAThousand(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()

	var b strings.Builder
	for i := range 1000 {
		fmt.Fprintf(&b, "SUBSCRIBE\nid:%d\ndestination:/orders\n\n\x00", i)
	}
	b.WriteString("SUBSCRIBE\nid:1000\ndestination:/orders\n\n\x00")
	go io.WriteString(c.conn, b.String())

	c.expectError("3001 Too many subscriptions", "A client can hold at most 1000 subscriptions")
}

func TestUnsubscribeIsRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})

	t.Run("no id", func(t *testing.T) {
		c := dial(t, addr)
		c.connect()
		c.write("UNSUBSCRIBE\n\n\x00")
		c.expectError("3100 Invalid UNSUBSCRIBE", "Wrong unsubscribe id, Id is required.")
	})

	t.Run("unknown id", func(t *testing.T) {
		c := dial(t, addr)
		c.connect()
		c.subscribe("id:a", "destination:/orders")
		c.write("UNSUBSCRIBE\nid:b\n\n\x00")
		c.expectError("3101 Unknown subscription", "No subscription with id b")
	})
}

func TestSubscribeAfterGatewayClosed(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	g.Close()

	c.write("SUBSCRIBE\nid:a\ndestination:/orders\n\n\x00")
	c.expectError("3000 Invalid SUBSCRIBE", "The server is shutting down.")
}

// A session that ends takes its subscriptions with it, so the Gateway stops the queue
// goroutine of every destination it alone subscribed to.
func TestErrorEndsSubscriptionsBeforeTheClientCloses(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:a", "destination:/orders")

	c.write("HELLO\n\n\x00")
	c.readError("2101 Invalid frame", "The frame could not be parsed.")

	// The client has not closed its side, so the connection is still open.
	deadline := time.Now().Add(time.Second)
	for {
		queues, err := g.Queues("")
		if err != nil {
			t.Fatal(err)
		}
		if len(queues) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the session still holds %+v after its ERROR frame", queues)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSessionEndCancelsItsSubscriptions(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	base := settledGoroutines()

	c := dial(t, addr)
	c.connect()
	for i := range 20 {
		c.subscribe(fmt.Sprintf("id:%d", i), fmt.Sprintf("destination:/orders/%d", i))
	}
	c.write("DISCONNECT\n\n\x00")
	c.expectClosed()

	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > base {
		t.Fatalf("%d goroutines after the session ended, want at most %d", n, base)
	}
}

// settledGoroutines returns the goroutine count once it has stopped changing.
func settledGoroutines() int {
	n := runtime.NumGoroutine()
	for same := 0; same < 10; {
		time.Sleep(10 * time.Millisecond)
		if now := runtime.NumGoroutine(); now == n {
			same++
		} else {
			n, same = now, 0
		}
	}
	return n
}
