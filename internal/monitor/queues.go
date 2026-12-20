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

package monitor

import (
	"errors"
	"fmt"
	"io"
	"net/http"
)

// ErrNoQueue is returned by Source.PurgeQueue for a destination that has no subscribers.
var ErrNoQueue = errors.New("the destination has no subscribers, so no queue")

// QueuePolicy is how the queue of one destination takes messages. A PATCH names the
// fields it changes.
type QueuePolicy struct {
	Paused             bool `json:"paused"`          // refusing every message sent to the destination
	MaxPendingBytes    int  `json:"maxPendingBytes"` // 0 is no limit
	ResumePendingBytes int  `json:"resumePendingBytes"`
}

// Purged is what a purge dropped from a queue.
type Purged struct {
	Messages int `json:"messages"`
	Bytes    int `json:"bytes"`
}

// queueTarget returns the group and the destination a request about one queue names in
// its query. It answers the request itself and returns ok false when the monitor has no
// token, or the destination is missing.
func queueTarget(w http.ResponseWriter, r *http.Request, token string) (group, destination string, ok bool) {
	if token == "" {
		writeError(w, http.StatusForbidden, "queues can be changed only when the monitor has a token")
		return "", "", false
	}
	q := r.URL.Query()
	if q.Get("destination") == "" {
		writeError(w, http.StatusBadRequest, "name the queue with ?destination=, and ?group= unless it is the default")
		return "", "", false
	}
	return q.Get("group"), q.Get("destination"), true
}

// patchQueue answers a PATCH of one queue: it changes the fields of its policy the body
// names and answers with the whole policy.
func patchQueue(src Source, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		group, destination, ok := queueTarget(w, r, token)
		if !ok {
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPatchBytes))
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("read the body: %v", err))
			return
		}
		const invalid = "the queue policy is not valid"
		if err := decodePatch(body, new(QueuePolicy), invalid); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		policy, err := src.UpdateQueue(group, destination, func(p *QueuePolicy) { _ = decodePatch(body, p, invalid) },
			r.RemoteAddr)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, policy)
	}
}

// resetQueue answers a DELETE of one queue: it takes away the policy of its own, and
// answers with the policy then in effect.
func resetQueue(src Source, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		group, destination, ok := queueTarget(w, r, token)
		if !ok {
			return
		}
		policy, err := src.ResetQueue(group, destination, r.RemoteAddr)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, policy)
	}
}

// purgeQueue answers a POST that purges one queue, with what it dropped.
func purgeQueue(src Source, token string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		group, destination, ok := queueTarget(w, r, token)
		if !ok {
			return
		}
		purged, err := src.PurgeQueue(group, destination, r.RemoteAddr)
		switch {
		case errors.Is(err, ErrNoQueue):
			writeError(w, http.StatusNotFound, err.Error())
		case err != nil:
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeJSON(w, http.StatusOK, purged)
		}
	}
}
