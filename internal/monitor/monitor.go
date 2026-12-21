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
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"runtime"
	"time"
)

// Snapshot is what the server looks like at one moment.
type Snapshot struct {
	Server      Server      `json:"server"`
	Runtime     Runtime     `json:"runtime"`
	Connections Connections `json:"connections"`
	SendQueues  SendQueues  `json:"sendQueues"`
	Dispatch    Dispatch    `json:"dispatch"`
	Stomp       Stomp       `json:"stomp"`
	Queues      []Queue     `json:"queues"`
}

// Server names the server and how long it has run.
type Server struct {
	Version      string    `json:"version"`
	StartedAt    time.Time `json:"startedAt"`
	Timestamp    time.Time `json:"timestamp"` // when the snapshot was taken
	UptimeMillis int64     `json:"uptimeMillis"`
}

// Runtime describes the Go runtime of the process.
type Runtime struct {
	Goroutines        int    `json:"goroutines"`
	GOMAXPROCS        int    `json:"gomaxprocs"`
	NumCPU            int    `json:"numCPU"`
	HeapAlloc         uint64 `json:"heapAlloc"`   // bytes of live and not yet collected objects
	HeapSys           uint64 `json:"heapSys"`     // bytes of heap memory taken from the OS
	HeapObjects       uint64 `json:"heapObjects"` // objects on the heap
	GCCycles          uint32 `json:"gcCycles"`
	GCPauseTotalNanos uint64 `json:"gcPauseTotalNanos"`
}

// Connections counts client connections and the STOMP sessions on them.
type Connections struct {
	Current       int    `json:"current"`
	Accepted      uint64 `json:"accepted"` // since the server started
	Closed        uint64 `json:"closed"`
	Sessions      int64  `json:"sessions"` // connections whose CONNECT was accepted
	Subscriptions int64  `json:"subscriptions"`
}

// SendQueues describes the bytes waiting to be written to clients.
type SendQueues struct {
	PendingBytes int `json:"pendingBytes"`
	NotWritable  int `json:"notWritable"` // connections over the high watermark, which miss messages
}

// Dispatch counts what happened to the messages clients sent, since the server started.
type Dispatch struct {
	Received        uint64 `json:"received"`
	Patterns        uint64 `json:"patterns"` // of those, sent to a pattern
	Queued          uint64 `json:"queued"`   // one per queue that took a message
	Dropped         uint64 `json:"dropped"`  // nobody subscribed
	RefusedFull     uint64 `json:"refusedFull"`
	RefusedTooLarge uint64 `json:"refusedTooLarge"`
	RefusedClosed   uint64 `json:"refusedClosed"`
	RefusedPaused   uint64 `json:"refusedPaused"`
	Purged          uint64 `json:"purged"`    // dropped by a purge of their queue
	Delivered       uint64 `json:"delivered"` // one per subscriber that took a message
	Skipped         uint64 `json:"skipped"`   // one per subscriber too slow to take it
}

// Stomp counts the ERROR frames sent, by error code.
type Stomp struct {
	ErrorsSent map[string]uint64 `json:"errorsSent"`
}

// Queue is what the queue of one destination holds. A destination with a policy of its own
// and no subscribers has no queue, and holds nothing.
type Queue struct {
	Group              string `json:"group"`
	Destination        string `json:"destination"`
	Subscribers        int    `json:"subscribers"`
	Messages           int    `json:"messages"`
	PendingBytes       int    `json:"pendingBytes"`
	MaxPendingBytes    int    `json:"maxPendingBytes"` // 0 is no limit
	ResumePendingBytes int    `json:"resumePendingBytes"`
	Full               bool   `json:"full"`
	Paused             bool   `json:"paused"` // refusing every message sent to the destination
	Custom             bool   `json:"custom"` // runs by a policy of its own rather than the settings
}

// Source is the server the handler reports on.
type Source interface {
	Snapshot() Snapshot
	// Queues returns the queues of group, or of every group when group is empty. An error
	// means the group name is invalid.
	Queues(group string) ([]Queue, error)
	// Settings returns the settings in effect.
	Settings() Settings
	// UpdateSettings calls change with the settings in effect, puts in effect the settings
	// change leaves, and returns the settings then in effect. An error means those
	// settings are not valid, and nothing changed. from is the address the request came
	// from, for the log.
	UpdateSettings(change func(*Settings), from string) (Settings, error)
	// UpdateQueue calls change with the policy in effect for destination in group, gives
	// the destination the policy change leaves as its own, and returns it. An error means
	// the group, the destination or the policy is not valid, and nothing changed. An empty
	// group is the default one.
	UpdateQueue(group, destination string, change func(*QueuePolicy), from string) (QueuePolicy, error)
	// ResetQueue takes away the policy of destination in group and returns the one then in
	// effect. An error means the group or the destination is not valid.
	ResetQueue(group, destination, from string) (QueuePolicy, error)
	// PurgeQueue drops the messages waiting in the queue of destination in group. It
	// returns ErrNoQueue for a destination without subscribers, and another error for an
	// invalid group or destination.
	PurgeQueue(group, destination, from string) (Purged, error)
}

// NewHandler returns the HTTP handler of the monitor. With a token, every request must
// carry it as "Authorization: Bearer <token>"; without one, the monitor is open to anyone
// who can reach it, but only for reading: a request that changes something gets 403.
func NewHandler(src Source, token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /monitor/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "up"})
	})
	mux.HandleFunc("GET /monitor/snapshot", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, src.Snapshot())
	})
	mux.HandleFunc("GET /monitor/queues", func(w http.ResponseWriter, r *http.Request) {
		queues, err := src.Queues(r.URL.Query().Get("group"))
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if queues == nil {
			queues = []Queue{}
		}
		writeJSON(w, http.StatusOK, queues)
	})
	mux.HandleFunc("GET /monitor/settings", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, src.Settings())
	})
	mux.HandleFunc("PATCH /monitor/settings", patchSettings(src, token))
	mux.HandleFunc("PATCH /monitor/queues", patchQueue(src, token))
	mux.HandleFunc("DELETE /monitor/queues", resetQueue(src, token))
	mux.HandleFunc("POST /monitor/queues/purge", purgeQueue(src, token))
	if token == "" {
		return mux
	}

	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Compared in constant time, so the time a refusal takes does not give the token away.
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "a valid bearer token is required")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ReadRuntime returns the state of the Go runtime. It stops the world for a moment to read
// the memory statistics.
func ReadRuntime() Runtime {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return Runtime{
		Goroutines:        runtime.NumGoroutine(),
		GOMAXPROCS:        runtime.GOMAXPROCS(0),
		NumCPU:            runtime.NumCPU(),
		HeapAlloc:         m.HeapAlloc,
		HeapSys:           m.HeapSys,
		HeapObjects:       m.HeapObjects,
		GCCycles:          m.NumGC,
		GCPauseTotalNanos: m.PauseTotalNs,
	}
}
