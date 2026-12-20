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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// ErrNoDestination is returned for a change of a queue that names no destination.
var ErrNoDestination = errors.New("no destination")

// QueuePolicy is how the queue of one destination takes messages.
type QueuePolicy struct {
	Paused             bool `json:"paused"`          // refusing every message sent to the destination
	MaxPendingBytes    int  `json:"maxPendingBytes"` // 0 is no limit
	ResumePendingBytes int  `json:"resumePendingBytes"`
}

// QueueChange names the fields of a queue policy to change and their new values; a nil
// field is left as it is. The server checks the values.
type QueueChange struct {
	Paused             *bool `json:"paused,omitempty"`
	MaxPendingBytes    *int  `json:"maxPendingBytes,omitempty"`
	ResumePendingBytes *int  `json:"resumePendingBytes,omitempty"`
}

// Empty reports whether c names no field.
func (c QueueChange) Empty() bool {
	return c == QueueChange{}
}

// Purged is what a purge dropped from a queue.
type Purged struct {
	Messages int `json:"messages"`
	Bytes    int `json:"bytes"`
}

// UpdateQueue changes the fields change names in the policy of destination in group, and
// returns the whole policy as it is then. An empty group is the default group. The monitor
// takes a change only when it has a token. A change the server refuses changes nothing and
// comes back as a *StatusError with the server's reason.
func (c *Client) UpdateQueue(ctx context.Context, group, destination string, change QueueChange) (QueuePolicy, error) {
	if change.Empty() {
		return QueuePolicy{}, ErrNoChange
	}
	path, err := queuePath("/monitor/queues", group, destination)
	if err != nil {
		return QueuePolicy{}, err
	}
	body, err := json.Marshal(change)
	if err != nil {
		return QueuePolicy{}, err
	}
	var p QueuePolicy
	err = c.do(ctx, http.MethodPatch, path, body, &p)
	return p, err
}

// ResetQueue takes away the policy of destination in group, which then follows the
// server's settings again, and returns the policy then in effect.
func (c *Client) ResetQueue(ctx context.Context, group, destination string) (QueuePolicy, error) {
	path, err := queuePath("/monitor/queues", group, destination)
	if err != nil {
		return QueuePolicy{}, err
	}
	var p QueuePolicy
	err = c.do(ctx, http.MethodDelete, path, nil, &p)
	return p, err
}

// PurgeQueue drops the messages waiting in the queue of destination in group, and returns
// what it dropped. A destination without subscribers has no queue, and the server answers
// 404.
func (c *Client) PurgeQueue(ctx context.Context, group, destination string) (Purged, error) {
	path, err := queuePath("/monitor/queues/purge", group, destination)
	if err != nil {
		return Purged{}, err
	}
	var p Purged
	err = c.do(ctx, http.MethodPost, path, nil, &p)
	return p, err
}

// queuePath returns path with the query that names destination in group.
func queuePath(path, group, destination string) (string, error) {
	if destination == "" {
		return "", ErrNoDestination
	}
	q := url.Values{"destination": {destination}}
	if group != "" {
		if !ValidGroup(group) {
			return "", fmt.Errorf("%w: %q", ErrInvalidGroup, group)
		}
		q.Set("group", group)
	}
	return path + "?" + q.Encode(), nil
}
