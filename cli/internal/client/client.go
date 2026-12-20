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

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// groupPattern is the rule the server holds group names to.
var groupPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// ErrInvalidGroup is returned for a group name the server would refuse.
var ErrInvalidGroup = errors.New("invalid group")

// ValidGroup reports whether the server accepts name as a group.
func ValidGroup(name string) bool {
	return groupPattern.MatchString(name)
}

// StatusError is an answer from the monitor other than 200 OK.
type StatusError struct {
	Code   int
	Reason string // the server's "error" field, if it sent one
}

func (e *StatusError) Error() string {
	msg := fmt.Sprintf("monitor answered %d %s", e.Code, http.StatusText(e.Code))
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

// Client reads the monitor at one address.
type Client struct {
	base  string
	token string
	http  *http.Client
}

// New returns a client for the monitor at addr, which is host:port or a URL. With a token,
// each request carries it as a bearer token. A request that takes longer than timeout
// fails.
func New(addr, token string, timeout time.Duration) *Client {
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	return &Client{
		base:  strings.TrimRight(addr, "/"),
		token: token,
		http:  &http.Client{Timeout: timeout},
	}
}

// Snapshot returns what the server looks like now.
func (c *Client) Snapshot(ctx context.Context) (Snapshot, error) {
	var s Snapshot
	err := c.do(ctx, http.MethodGet, "/monitor/snapshot", nil, &s)
	return s, err
}

// Queues returns the queues of group, or of every group when group is empty.
func (c *Client) Queues(ctx context.Context, group string) ([]Queue, error) {
	path := "/monitor/queues"
	if group != "" {
		if !ValidGroup(group) {
			return nil, fmt.Errorf("%w: %q", ErrInvalidGroup, group)
		}
		path += "?" + url.Values{"group": {group}}.Encode()
	}
	var queues []Queue
	err := c.do(ctx, http.MethodGet, path, nil, &queues)
	return queues, err
}

// do sends a request with the JSON body, if any, and decodes a 200 answer into v.
func (c *Client) do(ctx context.Context, method, path string, body []byte, v any) error {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		se := &StatusError{Code: resp.StatusCode}
		var body struct {
			Error string `json:"error"`
		}
		// Read only so far: a proxy in the way may answer with a whole page.
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&body) == nil {
			se.Reason = body.Error
		}
		return se
	}
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		return fmt.Errorf("read the answer to %s: %w", path, err)
	}
	return nil
}
