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

// Package monitor serves the state of a running server over HTTP, as JSON. It reads the
// state through a [Source] and knows nothing about STOMP or dispatch itself.
//
//	GET /monitor/health              {"status":"up"}
//	GET /monitor/snapshot            a [Snapshot]
//	GET /monitor/queues[?group=g]    the [Queue] list of one group, or of all
//
// Every endpoint only reads. With a token, each request must carry it as a bearer token.
package monitor
