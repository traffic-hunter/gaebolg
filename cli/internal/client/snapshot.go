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

import "time"

// Snapshot is what the server looked like at one moment.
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

// Runtime describes the Go runtime of the server process.
type Runtime struct {
	Goroutines        int    `json:"goroutines"`
	GOMAXPROCS        int    `json:"gomaxprocs"`
	NumCPU            int    `json:"numCPU"`
	HeapAlloc         uint64 `json:"heapAlloc"`
	HeapSys           uint64 `json:"heapSys"`
	HeapObjects       uint64 `json:"heapObjects"`
	GCCycles          uint32 `json:"gcCycles"`
	GCPauseTotalNanos uint64 `json:"gcPauseTotalNanos"`
}

// Connections counts client connections and the STOMP sessions on them.
type Connections struct {
	Current       int    `json:"current"`
	Accepted      uint64 `json:"accepted"`
	Closed        uint64 `json:"closed"`
	Sessions      int64  `json:"sessions"`
	Subscriptions int64  `json:"subscriptions"`
}

// SendQueues describes the bytes waiting to be written to clients.
type SendQueues struct {
	PendingBytes int `json:"pendingBytes"`
	NotWritable  int `json:"notWritable"`
}

// Dispatch counts what happened to the messages clients sent, since the server started.
type Dispatch struct {
	Received        uint64 `json:"received"`
	Patterns        uint64 `json:"patterns"`
	Queued          uint64 `json:"queued"`
	Dropped         uint64 `json:"dropped"`
	RefusedFull     uint64 `json:"refusedFull"`
	RefusedTooLarge uint64 `json:"refusedTooLarge"`
	RefusedClosed   uint64 `json:"refusedClosed"`
	RefusedPaused   uint64 `json:"refusedPaused"`
	Purged          uint64 `json:"purged"`
	Delivered       uint64 `json:"delivered"`
	Skipped         uint64 `json:"skipped"`
}

// Stomp counts the ERROR frames sent, by error code.
type Stomp struct {
	ErrorsSent map[string]uint64 `json:"errorsSent"`
}

// Queue is what the queue of one destination holds.
type Queue struct {
	Group              string `json:"group"`
	Destination        string `json:"destination"`
	Subscribers        int    `json:"subscribers"`
	Messages           int    `json:"messages"`
	PendingBytes       int    `json:"pendingBytes"`
	MaxPendingBytes    int    `json:"maxPendingBytes"` // 0 is no limit
	ResumePendingBytes int    `json:"resumePendingBytes"`
	Full               bool   `json:"full"`
	Paused             bool   `json:"paused"`
	Custom             bool   `json:"custom"` // runs by a policy of its own rather than the settings
}
