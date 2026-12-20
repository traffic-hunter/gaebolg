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
	"bufio"
	"encoding/binary"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/stomp"
)

// wsClient is a STOMP client over WebSocket in a test. It sends each string as one masked
// text frame, and reads the payloads of the server's frames as one stream.
type wsClient struct {
	t    *testing.T
	w    io.Writer
	br   *bufio.Reader
	send func(string)
	left int // payload bytes of the current frame not yet read
	d    *stomp.Decoder
}

// dialWS connects to addr, upgrades at path and checks that the server picked STOMP 1.2.
func dialWS(t *testing.T, addr, path string) *wsClient {
	t.Helper()

	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	req := "GET " + path + " HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Protocol: v10.stomp, v11.stomp, v12.stomp\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade answered with %d", resp.StatusCode)
	}
	if p := resp.Header.Get("Sec-WebSocket-Protocol"); p != "v12.stomp" {
		t.Errorf("subprotocol %q, want v12.stomp", p)
	}

	c := &wsClient{t: t, w: conn, br: br}
	c.send = func(s string) {
		t.Helper()

		key := [4]byte{1, 2, 3, 4}
		b := []byte{0x81}
		switch n := len(s); {
		case n < 126:
			b = append(b, 0x80|byte(n))
		case n <= 0xFFFF:
			b = binary.BigEndian.AppendUint16(append(b, 0x80|126), uint16(n))
		default:
			b = binary.BigEndian.AppendUint64(append(b, 0x80|127), uint64(n))
		}
		b = append(b, key[:]...)
		for i := range len(s) {
			b = append(b, s[i]^key[i%4])
		}
		if _, err := conn.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	c.d = stomp.NewDecoderSize(c, 1<<20)
	return c
}

// Read reads payload bytes. At a close frame, it answers with one and returns io.EOF.
func (c *wsClient) Read(p []byte) (int, error) {
	for c.left == 0 {
		op, n, err := c.header()
		if err != nil {
			return 0, err
		}
		if op == 0x8 {
			if _, err := c.br.Discard(n); err != nil {
				return 0, err
			}
			if _, err := c.w.Write([]byte{0x88, 0x80, 1, 2, 3, 4}); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		c.left = n
	}
	n, err := c.br.Read(p[:min(len(p), c.left)])
	c.left -= n
	return n, err
}

// header reads a frame header, which must be unmasked and final, and returns its opcode
// and payload length.
func (c *wsClient) header() (byte, int, error) {
	var b [8]byte
	if _, err := io.ReadFull(c.br, b[:2]); err != nil {
		return 0, 0, err
	}
	if b[0]&0x80 == 0 || b[1]&0x80 != 0 {
		c.t.Fatalf("frame header % x: the server sends final, unmasked frames", b[:2])
	}
	n := int(b[1] & 0x7F)
	switch n {
	case 126:
		if _, err := io.ReadFull(c.br, b[:2]); err != nil {
			return 0, 0, err
		}
		n = int(binary.BigEndian.Uint16(b[:2]))
	case 127:
		if _, err := io.ReadFull(c.br, b[:8]); err != nil {
			return 0, 0, err
		}
		n = int(binary.BigEndian.Uint64(b[:8]))
	}
	return b[0] & 0x0F, n, nil
}

func (c *wsClient) expect(command stomp.Command) stomp.Frame {
	c.t.Helper()

	f, err := c.d.ReadFrame()
	if err != nil {
		c.t.Fatalf("ReadFrame: %v", err)
	}
	if f.Command != command {
		c.t.Fatalf("got %s %v %q, want %s", f.Command, f.Headers, f.Body, command)
	}
	return f
}

func wsConnected(t *testing.T, addr, path string) *wsClient {
	t.Helper()

	c := dialWS(t, addr, path)
	c.send("CONNECT\naccept-version:1.2\nhost:localhost\n\n\x00")
	c.expect(stomp.Connected)
	return c
}

func TestWebSocketMessagesReachSubscribers(t *testing.T) {
	_, addr, _ := start(t, Config{WebSocketPath: "/stomp"})
	sub := wsConnected(t, addr, "/stomp")
	sub.send("SUBSCRIBE\nid:a\ndestination:/orders\nreceipt:sub\n\n\x00")
	sub.expect(stomp.Receipt)

	pub := wsConnected(t, addr, "/stomp")
	big := strings.Repeat("가", 30000)
	pub.send("SEND\ndestination:/orders\n\nhello\x00")
	pub.send("SEND\ndestination:/orders\n\n" + big + "\x00")

	for _, want := range []string{"hello", big} {
		f := sub.expect(stomp.Message)
		if string(f.Body) != want {
			t.Errorf("body is %.20q (%d bytes), want %.20q (%d bytes)", f.Body, len(f.Body), want, len(want))
		}
	}
}

// A frame may be split between messages, and a message may hold several frames.
func TestWebSocketFramesAreAStream(t *testing.T) {
	_, addr, _ := start(t, Config{WebSocketPath: "/"})
	c := dialWS(t, addr, "/")
	c.send("CONNECT\naccept-ver")
	c.send("sion:1.2\nhost:localhost\n\n\x00SUBSCRIBE\nid:a\ndestination:/x\nreceipt:r\n\n\x00\n")
	c.expect(stomp.Connected)
	c.expect(stomp.Receipt)
}

func TestWebSocketDisconnect(t *testing.T) {
	_, addr, _ := start(t, Config{WebSocketPath: "/stomp"})
	c := wsConnected(t, addr, "/stomp")
	c.send("DISCONNECT\nreceipt:bye\n\n\x00")
	c.expect(stomp.Receipt)

	if _, err := c.d.ReadFrame(); err != io.EOF {
		t.Errorf("after the receipt: got %v, want the close frame (io.EOF)", err)
	}
	if b, err := c.br.ReadByte(); err != io.EOF {
		t.Errorf("after the close frames: got byte %#x, %v; want the connection closed", b, err)
	}
}

// A server that speaks WebSocket answers plain STOMP with an HTTP error.
func TestWebSocketServerRefusesPlainSTOMP(t *testing.T) {
	_, addr, _ := start(t, Config{WebSocketPath: "/stomp"})
	conn := dial(t, addr)
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(conn, "CONNECT\naccept-version:1.2\nhost:localhost\n\n\x00"); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if line != "HTTP/1.1 400 Bad Request\r\n" {
		t.Errorf("got %q, want an HTTP 400 status line", line)
	}
}
