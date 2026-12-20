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

package ws

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
)

// Subprotocol is the WebSocket subprotocol of STOMP 1.2. The server picks it when the
// client offers it.
const Subprotocol = "v12.stomp"

// maxHeadSize is the most bytes an upgrade request may take, up to and including the blank
// line that ends it.
const maxHeadSize = 8 << 10

// acceptGUID is the value RFC 6455 adds to the key of the client to make the accept key.
const acceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

var errHeadTooLarge = errors.New("ws: the upgrade request is too large")

// handshakeError is an upgrade request the server refuses with an HTTP status.
type handshakeError struct {
	status int
	text   string
}

func (e *handshakeError) Error() string {
	return fmt.Sprintf("ws: upgrade refused with %d: %s", e.status, e.text)
}

// response returns the HTTP response that refuses the upgrade.
func (e *handshakeError) response() []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\n", e.status, http.StatusText(e.status))
	if e.status == http.StatusUpgradeRequired {
		b.WriteString("Sec-WebSocket-Version: 13\r\nUpgrade: websocket\r\n")
	}
	b.WriteString("Connection: close\r\nContent-Length: 0\r\n\r\n")
	return []byte(b.String())
}

func refuse(status int, format string, args ...any) error {
	return &handshakeError{status, fmt.Sprintf(format, args...)}
}

// headLimit fails reads once the upgrade request has used up maxHeadSize bytes, until
// lift is called.
type headLimit struct {
	r      io.Reader
	left   int
	lifted bool
}

func (l *headLimit) Read(p []byte) (int, error) {
	if l.lifted {
		return l.r.Read(p)
	}
	if l.left <= 0 {
		return 0, errHeadTooLarge
	}
	if len(p) > l.left {
		p = p[:l.left]
	}
	n, err := l.r.Read(p)
	l.left -= n
	return n, err
}

func (l *headLimit) lift() {
	l.lifted = true
}

// upgrade reads an upgrade request from r and returns the response that accepts it. It
// returns a *handshakeError for a request the server refuses, and the read error when the
// client left or was too slow.
func upgrade(r *bufio.Reader, path string) ([]byte, error) {
	req, err := http.ReadRequest(r)
	switch {
	case errors.Is(err, errHeadTooLarge):
		return nil, refuse(http.StatusRequestHeaderFieldsTooLarge, "the request is over %d bytes", maxHeadSize)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, os.ErrDeadlineExceeded), errors.Is(err, net.ErrClosed):
		return nil, err
	case err != nil:
		return nil, refuse(http.StatusBadRequest, "malformed request: %v", err)
	}

	if req.Method != http.MethodGet {
		return nil, refuse(http.StatusBadRequest, "method %s; an upgrade is a GET", req.Method)
	}
	if !req.ProtoAtLeast(1, 1) {
		return nil, refuse(http.StatusBadRequest, "%s; an upgrade needs HTTP/1.1", req.Proto)
	}
	if req.Host == "" {
		return nil, refuse(http.StatusBadRequest, "no Host header")
	}
	if !hasToken(req.Header, "Upgrade", "websocket", strings.EqualFold) {
		return nil, refuse(http.StatusBadRequest, "the Upgrade header does not name websocket")
	}
	if !hasToken(req.Header, "Connection", "upgrade", strings.EqualFold) {
		return nil, refuse(http.StatusBadRequest, "the Connection header does not name upgrade")
	}
	if v := req.Header.Get("Sec-WebSocket-Version"); v != "13" {
		return nil, refuse(http.StatusUpgradeRequired, "WebSocket version %q; the server speaks 13", v)
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	if k, err := base64.StdEncoding.DecodeString(key); err != nil || len(k) != 16 {
		return nil, refuse(http.StatusBadRequest, "Sec-WebSocket-Key %q is not 16 bytes in base64", key)
	}
	if req.URL.Path != path {
		return nil, refuse(http.StatusNotFound, "path %q; the server upgrades %q", req.URL.Path, path)
	}

	var b strings.Builder
	b.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n")
	b.WriteString("Sec-WebSocket-Accept: " + acceptKey(key) + "\r\n")
	if hasToken(req.Header, "Sec-WebSocket-Protocol", Subprotocol, equal) {
		b.WriteString("Sec-WebSocket-Protocol: " + Subprotocol + "\r\n")
	}
	b.WriteString("\r\n")
	return []byte(b.String()), nil
}

// acceptKey returns the Sec-WebSocket-Accept value for the key a client sent.
func acceptKey(key string) string {
	sum := sha1.Sum([]byte(key + acceptGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// hasToken reports whether a header of h named name lists token. Upgrade and Connection
// tokens ignore case, and subprotocol names do not.
func hasToken(h http.Header, name, token string, same func(a, b string) bool) bool {
	for _, v := range h.Values(name) {
		for t := range strings.SplitSeq(v, ",") {
			if same(strings.TrimSpace(t), token) {
				return true
			}
		}
	}
	return false
}

func equal(a, b string) bool {
	return a == b
}
