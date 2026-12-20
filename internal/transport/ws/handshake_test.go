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
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

// The key and accept value from RFC 6455, section 1.3.
const (
	sampleKey    = "dGhlIHNhbXBsZSBub25jZQ=="
	sampleAccept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
)

// request returns an upgrade request for path with the headers that make it valid,
// changed by edit: a header mapped to "" is left out.
func request(method, path string, edit map[string]string) string {
	headers := []string{"Host", "Upgrade", "Connection", "Sec-WebSocket-Version", "Sec-WebSocket-Key"}
	values := map[string]string{
		"Host":                  "localhost",
		"Upgrade":               "websocket",
		"Connection":            "Upgrade",
		"Sec-WebSocket-Version": "13",
		"Sec-WebSocket-Key":     sampleKey,
	}
	for k, v := range edit {
		if _, ok := values[k]; !ok {
			headers = append(headers, k)
		}
		values[k] = v
	}

	var b strings.Builder
	b.WriteString(method + " " + path + " HTTP/1.1\r\n")
	for _, k := range headers {
		if values[k] != "" {
			b.WriteString(k + ": " + values[k] + "\r\n")
		}
	}
	b.WriteString("\r\n")
	return b.String()
}

func upgradeString(req, path string) (*http.Response, error) {
	resp, err := upgrade(bufio.NewReader(strings.NewReader(req)), path)
	if err != nil {
		return nil, err
	}
	return http.ReadResponse(bufio.NewReader(strings.NewReader(string(resp))), nil)
}

func TestUpgradeAccepts(t *testing.T) {
	tests := []struct {
		name     string
		req      string
		path     string
		protocol string
	}{
		{"the sample request", request("GET", "/", nil), "/", ""},
		{"another path", request("GET", "/stomp", nil), "/stomp", ""},
		{"a query string", request("GET", "/stomp?token=abc", nil), "/stomp", ""},
		{"tokens in a list and in any case", request("GET", "/", map[string]string{
			"Upgrade":    "WebSocket",
			"Connection": "keep-alive, upgrade",
		}), "/", ""},
		{"STOMP 1.2 offered", request("GET", "/", map[string]string{
			"Sec-WebSocket-Protocol": "v10.stomp, v11.stomp, v12.stomp",
		}), "/", Subprotocol},
		{"only other subprotocols offered", request("GET", "/", map[string]string{
			"Sec-WebSocket-Protocol": "v10.stomp, v11.stomp",
		}), "/", ""},
		{"a subprotocol name in another case", request("GET", "/", map[string]string{
			"Sec-WebSocket-Protocol": "V12.STOMP",
		}), "/", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := upgradeString(tt.req, tt.path)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusSwitchingProtocols {
				t.Errorf("status %d, want 101", resp.StatusCode)
			}
			for name, want := range map[string]string{
				"Upgrade":                "websocket",
				"Connection":             "Upgrade",
				"Sec-WebSocket-Accept":   sampleAccept,
				"Sec-WebSocket-Protocol": tt.protocol,
			} {
				if got := resp.Header.Get(name); got != want {
					t.Errorf("%s is %q, want %q", name, got, want)
				}
			}
		})
	}
}

func TestUpgradeRefuses(t *testing.T) {
	tests := []struct {
		name   string
		req    string
		status int
	}{
		{"POST", request("POST", "/", nil), http.StatusBadRequest},
		{"HTTP/1.0", strings.Replace(request("GET", "/", nil), "HTTP/1.1", "HTTP/1.0", 1), http.StatusBadRequest},
		{"no Host", request("GET", "/", map[string]string{"Host": ""}), http.StatusBadRequest},
		{"no Upgrade", request("GET", "/", map[string]string{"Upgrade": ""}), http.StatusBadRequest},
		{"Upgrade to h2c", request("GET", "/", map[string]string{"Upgrade": "h2c"}), http.StatusBadRequest},
		{"no Connection", request("GET", "/", map[string]string{"Connection": ""}), http.StatusBadRequest},
		{"Connection keep-alive", request("GET", "/", map[string]string{"Connection": "keep-alive"}), http.StatusBadRequest},
		{"no version", request("GET", "/", map[string]string{"Sec-WebSocket-Version": ""}), http.StatusUpgradeRequired},
		{"version 8", request("GET", "/", map[string]string{"Sec-WebSocket-Version": "8"}), http.StatusUpgradeRequired},
		{"no key", request("GET", "/", map[string]string{"Sec-WebSocket-Key": ""}), http.StatusBadRequest},
		{"a key that is not base64", request("GET", "/", map[string]string{"Sec-WebSocket-Key": "not base64!"}), http.StatusBadRequest},
		{"a key of 15 bytes", request("GET", "/", map[string]string{"Sec-WebSocket-Key": "AAAAAAAAAAAAAAAAAAAA"}), http.StatusBadRequest},
		{"another path", request("GET", "/other", nil), http.StatusNotFound},
		{"a path under it", request("GET", "/stomp/x", nil), http.StatusNotFound},
		{"not HTTP", "CONNECT\naccept-version:1.2\n\n\x00", http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := "/"
			if strings.HasPrefix(tt.name, "a path") {
				path = "/stomp"
			}
			_, err := upgradeString(tt.req, path)
			var he *handshakeError
			if !errors.As(err, &he) {
				t.Fatalf("got %v, want a refusal with %d", err, tt.status)
			}
			if he.status != tt.status {
				t.Errorf("status %d, want %d (%s)", he.status, tt.status, he.text)
			}

			resp, err := http.ReadResponse(bufio.NewReader(strings.NewReader(string(he.response()))), nil)
			if err != nil {
				t.Fatalf("the refusal is not an HTTP response: %v", err)
			}
			if resp.StatusCode != tt.status || !resp.Close {
				t.Errorf("refusal: status %d, Connection: close %v", resp.StatusCode, resp.Close)
			}
			if tt.status == http.StatusUpgradeRequired && resp.Header.Get("Sec-WebSocket-Version") != "13" {
				t.Errorf("426 without Sec-WebSocket-Version: 13")
			}
		})
	}
}

func TestUpgradeRefusesALargeRequest(t *testing.T) {
	req := request("GET", "/", map[string]string{"X-Padding": strings.Repeat("a", maxHeadSize)})
	limit := &headLimit{r: strings.NewReader(req), left: maxHeadSize}

	_, err := upgrade(bufio.NewReaderSize(limit, readBufferSize), "/")
	var he *handshakeError
	if !errors.As(err, &he) || he.status != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("got %v, want a refusal with 431", err)
	}
}

func TestUpgradeAcceptsARequestAtTheLimit(t *testing.T) {
	short := request("GET", "/", map[string]string{"X-Padding": "a"})
	req := request("GET", "/", map[string]string{"X-Padding": strings.Repeat("a", maxHeadSize-len(short)+1)})
	if len(req) != maxHeadSize {
		t.Fatalf("the request is %d bytes, want %d", len(req), maxHeadSize)
	}
	limit := &headLimit{r: strings.NewReader(req), left: maxHeadSize}

	if _, err := upgrade(bufio.NewReaderSize(limit, readBufferSize), "/"); err != nil {
		t.Errorf("a request of %d bytes: %v", maxHeadSize, err)
	}
}

// A client that leaves is not refused: there is nobody to answer.
func TestUpgradeReturnsReadErrors(t *testing.T) {
	full := request("GET", "/", nil)
	for _, in := range []string{"", full[:strings.Index(full, "\n")+1]} {
		_, err := upgrade(bufio.NewReader(strings.NewReader(in)), "/")
		var he *handshakeError
		if errors.As(err, &he) || !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%q: got %v, want io.EOF or io.ErrUnexpectedEOF", in, err)
		}
	}
}

func TestHeadLimitLifts(t *testing.T) {
	limit := &headLimit{r: strings.NewReader("abcdef"), left: 2}
	b := make([]byte, 8)
	if n, _ := limit.Read(b); n != 2 {
		t.Fatalf("read %d bytes under a limit of 2", n)
	}
	if _, err := limit.Read(b); err != errHeadTooLarge {
		t.Fatalf("got %v past the limit, want errHeadTooLarge", err)
	}
	limit.lift()
	if n, err := limit.Read(b); n != 4 || err != nil {
		t.Errorf("after lift: read %d bytes, %v", n, err)
	}
}
