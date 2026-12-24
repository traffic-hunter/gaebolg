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
	"slices"
	"testing"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// pauseDestination pauses destination in the default group of g.
func pauseDestination(t *testing.T, g *dispatch.Gateway, destination string) {
	t.Helper()

	if _, _, err := g.SetPolicy("", destination, func(p *dispatch.Policy) error {
		p.Paused = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPatternSubscribeGetsEveryDestinationItMatches(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:all", "destination:/orders/*")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders/a/x\n\nskipped\x00")
	pub.write("SEND\ndestination:/orders/a\n\none\x00")
	pub.write("SEND\ndestination:/orders/b\n\ntwo\x00")
	pub.write("SEND\ndestination:/orders\nreceipt:last\n\nskipped\x00")
	pub.expectReceipt("last")

	// Each destination has a queue of its own, so the two may come in either order.
	var got []string
	for range 2 {
		f := sub.readMessage()
		checkHeader(t, f, HeaderSubscription, "all")
		d, _ := f.Header(HeaderDestination)
		got = append(got, d+" "+string(f.Body))
	}
	slices.Sort(got)
	if want := []string{"/orders/a one", "/orders/b two"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestUnsubscribeFromAPattern(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:all", "destination:/**")
	sub.subscribe("id:a", "destination:/orders/a")

	sub.write("UNSUBSCRIBE\nid:all\nreceipt:u\n\n\x00")
	sub.expectReceipt("u")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders/b\n\nnobody\x00")
	pub.write("SEND\ndestination:/orders/a\n\nhello\x00")

	f := sub.readMessage()
	checkHeader(t, f, HeaderSubscription, "a")
	if string(f.Body) != "hello" {
		t.Fatalf("body is %q, want the message to /orders/a", f.Body)
	}
}

func TestPatternSendReachesEveryQueueItMatches(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	subs := map[string]*client{}
	for _, destination := range []string{"/orders/a", "/orders/b", "/orders/a/x"} {
		c := dial(t, addr)
		c.connect()
		c.subscribe("id:s", "destination:"+destination)
		subs[destination] = c
	}

	pub := dial(t, addr)
	session := connectAs(pub)
	pub.write("SEND\ndestination:/orders/*\nreceipt:s-1\n\nhello\x00")
	receipt := pub.expectReceipt("s-1")
	checkHeader(t, receipt, HeaderQueued, "2")
	checkHeader(t, receipt, HeaderRefused, "0")
	id := checkMessageID(t, receipt, session, 1)

	for _, destination := range []string{"/orders/a", "/orders/b"} {
		f := subs[destination].readMessage()
		// Each subscriber sees the destination of its own queue, not the pattern.
		checkHeader(t, f, HeaderDestination, destination)
		checkHeader(t, f, HeaderMessageID, id)
		if string(f.Body) != "hello" {
			t.Errorf("subscriber of %s got %q, want %q", destination, f.Body, "hello")
		}
	}

	// Nothing reached /orders/a/x: a later message to it comes first.
	pub.write("SEND\ndestination:/orders/a/x\n\nlater\x00")
	if f := subs["/orders/a/x"].readMessage(); string(f.Body) != "later" {
		t.Fatalf("subscriber of /orders/a/x got %q first, want %q", f.Body, "later")
	}
}

func TestPatternSendWithNoQueue(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	// A pattern subscription alone makes no queue, so the pattern SEND has nowhere to go.
	c.subscribe("id:all", "destination:/orders/*")

	c.write("SEND\ndestination:/orders/*\nreceipt:s-1\n\nhello\x00")
	f := c.expectReceipt("s-1")
	checkHeader(t, f, HeaderQueued, "0")
	checkHeader(t, f, HeaderRefused, "0")
}

func TestPatternSendPartlyRefused(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	open := dial(t, addr)
	open.connect()
	open.subscribe("id:s", "destination:/orders/a")
	paused := dial(t, addr)
	paused.connect()
	paused.subscribe("id:s", "destination:/orders/b")
	pauseDestination(t, g, "/orders/b")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders/*\nreceipt:s-1\n\nhello\x00")
	f := pub.expectReceipt("s-1")
	checkHeader(t, f, HeaderQueued, "1")
	checkHeader(t, f, HeaderRefused, "1")

	open.readMessage()
}

func TestPatternSendRefusedByEveryQueue(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	for _, destination := range []string{"/orders/a", "/orders/b"} {
		c := dial(t, addr)
		c.connect()
		c.subscribe("id:s", "destination:"+destination)
		pauseDestination(t, g, destination)
	}

	pub := dial(t, addr)
	session := connectAs(pub)
	// No queue took the first, so it has no receipt.
	pub.write("SEND\ndestination:/orders/*\nreceipt:s-1\n\nhello\x00")
	pub.write("SEND\ndestination:/payments/*\nreceipt:s-2\n\nhello\x00")
	checkMessageID(t, pub.expectReceipt("s-2"), session, 2)
}

func TestReceiptOfASendToOneDestinationHasNoCounts(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:s", "destination:/orders/a")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders/a\nreceipt:s-1\n\nhello\x00")
	f := pub.expectReceipt("s-1")
	checkNoHeader(t, f, HeaderQueued)
	checkNoHeader(t, f, HeaderRefused)
}

func TestInvalidPatternIsRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})

	sub := dial(t, addr)
	sub.connect()
	sub.write("SUBSCRIBE\nid:s\ndestination:/orders/ord*\n\n\x00")
	sub.expectError("3000 Invalid SUBSCRIBE", "Invalid routing key: /orders/ord*")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders/***\n\nhello\x00")
	pub.expectError("3200 Invalid SEND", "Invalid routing key: /orders/***")
}
