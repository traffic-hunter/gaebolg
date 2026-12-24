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
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

var (
	// sessionIDPattern matches a session id: 13 characters of base32.
	sessionIDPattern = regexp.MustCompile(`^[A-Z2-7]{13}$`)
	// messageIDPattern matches a message-id: G-, the id of the session that sent it, the
	// time in UTC as yyyyMMddHHmmssSSS, and the number of the SEND in its session.
	messageIDPattern = regexp.MustCompile(`^G-([A-Z2-7]{13})-([0-9]{17})-([0-9]+)$`)
)

// checkMessageID checks that f carries the message-id of the nth SEND of session, sent
// within the last minute, and returns it.
func checkMessageID(t *testing.T, f Frame, session string, n int) string {
	t.Helper()

	id, _ := f.Header(HeaderMessageID)
	m := messageIDPattern.FindStringSubmatch(id)
	if m == nil {
		t.Fatalf("message-id of the %s frame is %q, want G-<session>-<time>-<n>", f.Command, id)
	}
	if m[1] != session {
		t.Errorf("message-id %q names the session %s, want %s", id, m[1], session)
	}
	if m[3] != strconv.Itoa(n) {
		t.Errorf("message-id %q has the number %s, want %d", id, m[3], n)
	}
	at, err := time.Parse("20060102150405.000", m[2][:14]+"."+m[2][14:])
	if err != nil {
		t.Errorf("message-id %q has the time %s: %v", id, m[2], err)
	} else if since := time.Since(at); since < -time.Second || since > time.Minute {
		t.Errorf("message-id %q has the time %s, %v from now", id, m[2], -since)
	}
	return id
}

// connectAs connects c and returns the id of its session.
func connectAs(c *client) string {
	session, _ := c.connect().Header(HeaderSession)
	return session
}

func TestMessageID(t *testing.T) {
	seoul := time.FixedZone("KST", 9*60*60)
	cases := []struct {
		at   time.Time
		n    uint64
		want string
	}{
		{time.Date(2026, 12, 20, 15, 15, 30, 123_456_789, seoul), 42, "G-ABCDEFGHIJKLM-20261220061530123-42"},
		{time.Date(2026, 1, 2, 3, 4, 5, 7_000_000, time.UTC), 1, "G-ABCDEFGHIJKLM-20260102030405007-1"},
		{time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), 1<<64 - 1, "G-ABCDEFGHIJKLM-20260102030405000-18446744073709551615"},
	}
	for _, tc := range cases {
		if got := messageID("ABCDEFGHIJKLM", tc.at, tc.n); got != tc.want {
			t.Errorf("messageID(%v, %d) = %q, want %q", tc.at, tc.n, got, tc.want)
		}
	}
}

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
	session := connectAs(pub)
	pub.write("SEND\ndestination:/orders\ncontent-type:text/plain\nreceipt:s-1\n\nhello\x00")
	receipt := pub.expectReceipt("s-1")

	f := sub.readMessage()
	checkHeader(t, f, HeaderDestination, "/orders")
	checkHeader(t, f, HeaderSubscription, "sub-1")
	checkHeader(t, f, HeaderContentType, "text/plain")
	checkHeader(t, f, HeaderContentLength, "5")
	checkNoHeader(t, f, HeaderGroup)
	if string(f.Body) != "hello" {
		t.Errorf("body is %q, want %q", f.Body, "hello")
	}
	id := checkMessageID(t, f, session, 1)
	// The receipt tells the sender the id its subscribers see.
	checkHeader(t, receipt, HeaderMessageID, id)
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

func TestSendPassesItsOwnHeadersOn(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()
	c.subscribe("id:sub-1", "destination:/orders/*")

	c.write("SEND\ndestination:/orders/a\nx-trace:abc\npriority:\nx\\cname:a\\nb\nversion:7\nx-trace:again\n\nhello\x00")

	f := c.readMessage()
	checkHeader(t, f, "x-trace", "abc")
	checkHeader(t, f, "priority", "")
	checkHeader(t, f, "x:name", "a\nb")
	checkHeader(t, f, "version", "7") // means something in CONNECTED only
}

// The headers with a meaning in SEND or MESSAGE stay between the server and one client, so a
// sender can neither forge what the server says nor show its subscribers a password.
func TestSendKeepsStandardHeadersBack(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	session := connectAs(c)
	c.subscribe("id:sub-1", "destination:/orders")

	c.write("SEND\ndestination:/orders\nmessage-id:forged\nsubscription:forged\nack:forged\n" +
		"login:me\npasscode:secret\ngroup:default\ncontent-length:5\n\nhello\x00")

	f := c.readMessage()
	checkMessageID(t, f, session, 1)
	checkHeader(t, f, HeaderSubscription, "sub-1")
	for _, name := range []HeaderName{HeaderAck, HeaderLogin, HeaderPasscode, HeaderGroup} {
		checkNoHeader(t, f, name)
	}
}

func TestMessagesOfASessionAreNumbered(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:a", "destination:/orders")

	pub := dial(t, addr)
	session := connectAs(pub)
	pub.write("SEND\ndestination:/orders\n\none\x00SEND\ndestination:/orders\n\ntwo\x00")
	checkMessageID(t, sub.readMessage(), session, 1)
	checkMessageID(t, sub.readMessage(), session, 2)

	// Another session counts from 1 under its own id.
	other := dial(t, addr)
	otherSession := connectAs(other)
	if otherSession == session {
		t.Fatalf("both sessions have the id %s", session)
	}
	other.write("SEND\ndestination:/orders\n\nthree\x00")
	checkMessageID(t, sub.readMessage(), otherSession, 1)
}

func TestReceiptsOfOtherFramesHaveNoMessageID(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	c.connect()

	c.write("SUBSCRIBE\nid:a\ndestination:/orders\nreceipt:r-1\n\n\x00")
	checkNoHeader(t, c.expectReceipt("r-1"), HeaderMessageID)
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
			session := connectAs(c)
			c.write("SEND\n" + lines(tc.headers) + "\nhello\x00")
			checkMessageID(t, c.expectError("3200 Invalid SEND", tc.detail), session, 1)
		})
	}
}

func TestSendLargerThanQueueLimit(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{MaxPendingBytes: 10})
	c := dial(t, addr)
	session := connectAs(c)

	c.write("SEND\ndestination:/orders\ngroup:teamA\n\n12345678901\x00")
	f := c.expectError("1002 Message too large",
		"Dispatcher queue refused the message. group=teamA, destination=/orders, reason=TOO_LARGE")
	checkMessageID(t, f, session, 1)
}

func TestSendToFullQueue(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{MaxPendingBytes: 10})
	h := newHolder(t)
	if _, err := g.Subscribe("", "/orders", h); err != nil {
		t.Fatal(err)
	}

	c := dial(t, addr)
	session := connectAs(c)
	c.write("SEND\ndestination:/orders\nreceipt:s-1\n\n1234567890\x00")
	checkMessageID(t, c.expectReceipt("s-1"), session, 1)
	select {
	case <-h.entered:
	case <-time.After(time.Second):
		t.Fatal("Deliver was not called")
	}

	c.write("SEND\ndestination:/orders\nreceipt:s-2\n\nx\x00") // waits, and is dropped
	c.write("SEND\ndestination:/payments\nreceipt:s-3\n\nx\x00")
	checkMessageID(t, c.expectReceipt("s-3"), session, 3)
	if n := g.Stats().RefusedFull; n != 1 {
		t.Errorf("counted %d messages refused, want 1", n)
	}
}

func TestSendWaitsForAFullQueue(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{MaxPendingBytes: 10})
	h := newHolder(t)
	if _, err := g.Subscribe("", "/orders", h); err != nil {
		t.Fatal(err)
	}

	c := dial(t, addr)
	session := connectAs(c)
	c.write("SEND\ndestination:/orders\nreceipt:s-1\n\n1234567890\x00")
	c.expectReceipt("s-1")
	c.write("SEND\ndestination:/orders\nreceipt:s-2\n\nx\x00")
	time.Sleep(100 * time.Millisecond) // the SEND most likely waits by now
	h.release <- struct{}{}
	checkMessageID(t, c.expectReceipt("s-2"), session, 2)
}

func TestSendToPausedDestination(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	if _, _, err := g.SetPolicy("teamA", "/orders", func(p *dispatch.Policy) error {
		p.Paused = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c := dial(t, addr)
	session := connectAs(c)

	// The sender stays connected, and a receipt that does not come says the message is lost.
	c.write("SEND\ndestination:/orders\ngroup:teamA\n\nhello\x00")
	c.write("SEND\ndestination:/orders\ngroup:teamA\nreceipt:s-2\n\nhello\x00")
	c.write("SEND\ndestination:/orders\nreceipt:s-3\n\nhello\x00")
	checkMessageID(t, c.expectReceipt("s-3"), session, 3)

	if _, _, err := g.SetPolicy("teamA", "/orders", func(p *dispatch.Policy) error {
		p.Paused = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c.write("SEND\ndestination:/orders\ngroup:teamA\nreceipt:s-4\n\nhello\x00")
	checkMessageID(t, c.expectReceipt("s-4"), session, 4)
}

func TestDroppedSendsAreLogged(t *testing.T) {
	var logged lockedBuilder
	addr, g := startGateway(t,
		Options{Logger: slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))},
		dispatch.Options{})
	if _, _, err := g.SetPolicy("", "/orders", func(p *dispatch.Policy) error {
		p.Paused = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	c := dial(t, addr)
	session := connectAs(c)
	for range 3 {
		c.write("SEND\ndestination:/orders\n\nhello\x00")
	}
	c.write("DISCONNECT\n\n\x00")
	c.expectClosed()

	// The first is warned of at once, and the others when the session ends.
	for deadline := time.Now().Add(time.Second); strings.Count(logged.String(), "level=WARN") < 2; {
		if time.Now().After(deadline) {
			t.Fatalf("the log has no second warning:\n%s", logged.String())
		}
		time.Sleep(time.Millisecond)
	}
	var warnings []string
	debug := 0
	for line := range strings.Lines(logged.String()) {
		switch {
		case strings.Contains(line, "level=WARN"):
			warnings = append(warnings, line)
		case strings.Contains(line, "dropped a message") && strings.Contains(line, "message-id=G-"+session):
			debug++
		}
	}
	for i, want := range []string{"messages=1 ", "messages=2 "} {
		if w := warnings[i]; !strings.Contains(w, want) || !strings.Contains(w, "destination=/orders") ||
			!strings.Contains(w, "group=default") || !strings.Contains(w, "queue paused") {
			t.Errorf("warning %d is %q, want %q with the group, the destination and the reason", i, w, want)
		}
	}
	if debug != 3 {
		t.Errorf("%d dropped messages are logged by their message-id, want 3:\n%s", debug, logged.String())
	}
}

func TestDropWarningsAreSpacedOut(t *testing.T) {
	var d dropWarning
	start := time.Now()
	for _, tc := range []struct {
		after time.Duration
		want  int
	}{
		{0, 1}, {time.Second, 0}, {9 * time.Second, 0}, {10 * time.Second, 3}, {11 * time.Second, 0},
		{30 * time.Second, 2}, {31 * time.Second, 0},
	} {
		if got := d.add(start.Add(tc.after)); got != tc.want {
			t.Errorf("a message dropped after %v: warn of %d, want %d", tc.after, got, tc.want)
		}
	}
	if d.count != 1 {
		t.Errorf("%d messages are left to warn of, want 1", d.count)
	}
}

func TestSendAfterGatewayClosed(t *testing.T) {
	addr, g := startGateway(t, Options{}, dispatch.Options{})
	c := dial(t, addr)
	session := connectAs(c)
	g.Close()

	c.write("SEND\ndestination:/orders\n\nhello\x00")
	checkMessageID(t, c.expectError("3201 Dispatch failed", "Failed to dispatch inbound SEND frame."), session, 1)
}

func TestRefusedSendIsLoggedWithItsMessageID(t *testing.T) {
	var logged lockedBuilder
	addr, _ := startGateway(t,
		Options{Logger: slog.New(slog.NewTextHandler(&logged, nil))},
		dispatch.Options{MaxPendingBytes: 10})
	c := dial(t, addr)
	session := connectAs(c)

	c.write("SEND\ndestination:/orders\n\n12345678901\x00")
	id := checkMessageID(t, c.expectError("1002 Message too large",
		"Dispatcher queue refused the message. group=default, destination=/orders, reason=TOO_LARGE"),
		session, 1)
	// The session logs before it sends the ERROR frame, so the line is there by now.
	if s := logged.String(); !strings.Contains(s, "message-id="+id) || !strings.Contains(s, "session="+session) {
		t.Errorf("the log does not name message-id=%s and session=%s:\n%s", id, session, s)
	}
}
