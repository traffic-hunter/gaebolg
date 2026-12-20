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
	"regexp"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// uuidPattern matches a version 4 UUID, the form of a message-id.
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// holder is a Subscriber that holds the first message until the test lets it go, so the
// bytes of a queue stay counted.
type holder struct {
	entered chan struct{}
	release chan struct{}
}

func newHolder(t *testing.T) *holder {
	h := &holder{entered: make(chan struct{}, 8), release: make(chan struct{})}
	t.Cleanup(func() { close(h.release) })
	return h
}

func (h *holder) Deliver(dispatch.Message) bool {
	h.entered <- struct{}{}
	<-h.release
	return true
}

func TestSendReachesSubscribers(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:sub-1", "destination:/orders")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders\ncontent-type:text/plain\nreceipt:s-1\n\nhello\x00")
	pub.expectReceipt("s-1")

	f := sub.readMessage()
	checkHeader(t, f, HeaderDestination, "/orders")
	checkHeader(t, f, HeaderSubscription, "sub-1")
	checkHeader(t, f, HeaderContentType, "text/plain")
	checkHeader(t, f, HeaderContentLength, "5")
	checkNoHeader(t, f, HeaderGroup)
	if string(f.Body) != "hello" {
		t.Errorf("body is %q, want %q", f.Body, "hello")
	}
	if id, _ := f.Header(HeaderMessageID); !uuidPattern.MatchString(id) {
		t.Errorf("message-id is %q, want a UUID", id)
	}
}

func TestSendInGroup(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:a", "destination:/orders", "group:teamA")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders\ngroup:teamA\n\nhi\x00")

	f := sub.readMessage()
	checkHeader(t, f, HeaderSubscription, "a")
	checkHeader(t, f, HeaderGroup, "teamA")
}

func TestEveryMessageHasItsOwnID(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:a", "destination:/orders")

	pub := dial(t, addr)
	pub.connect()
	pub.write("SEND\ndestination:/orders\n\none\x00SEND\ndestination:/orders\n\ntwo\x00")

	first, _ := sub.readMessage().Header(HeaderMessageID)
	second, _ := sub.readMessage().Header(HeaderMessageID)
	if first == second {
		t.Errorf("both messages have the id %q", first)
	}
}

func TestSendWithoutSubscribers(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()

	// The message is dropped and the client is not told.
	c.write("SEND\ndestination:/orders\nreceipt:s-1\n\nhello\x00")
	c.expectReceipt("s-1")
}

func TestSendIsRejected(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})

	cases := []struct {
		name    string
		headers []string
		detail  string
	}{
		{"no destination", nil, "Wrong send destination id, Id is required."},
		{"blank destination", []string{"destination: "}, "Wrong send destination id, Id is required."},
		{"invalid destination", []string{"destination:orders"}, "Invalid routing key: orders"},
		{"invalid group", []string{"destination:/orders", "group:team.a"}, "Invalid group name: team.a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write("SEND\n" + lines(tc.headers) + "\nhello\x00")
			c.expectError("3200 Invalid SEND", tc.detail)
		})
	}
}

func TestSendLargerThanQueueLimit(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{MaxPendingBytes: 10})
	c := dial(t, addr)
	c.connect()

	c.write("SEND\ndestination:/orders\ngroup:teamA\n\n12345678901\x00")
	c.expectError("1002 Message too large",
		"Dispatcher queue refused the message. group=teamA, destination=/orders, reason=TOO_LARGE")
}

func TestSendToFullQueue(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{MaxPendingBytes: 10})
	h := newHolder(t)
	if _, err := g.Subscribe("", "/orders", h); err != nil {
		t.Fatal(err)
	}

	c := dial(t, addr)
	c.connect()
	c.write("SEND\ndestination:/orders\nreceipt:s-1\n\n1234567890\x00")
	c.expectReceipt("s-1")
	select {
	case <-h.entered:
	case <-time.After(time.Second):
		t.Fatal("Deliver was not called")
	}

	c.write("SEND\ndestination:/orders\n\nx\x00")
	c.expectError("1000 Queue full",
		"Dispatcher queue refused the message. group=default, destination=/orders, reason=FULL")
}

func TestSendAfterGatewayClosed(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	g.Close()

	c.write("SEND\ndestination:/orders\n\nhello\x00")
	c.expectError("3201 Dispatch failed", "Failed to dispatch inbound SEND frame.")
}
