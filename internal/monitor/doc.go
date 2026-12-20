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

// Package monitor serves the state of a running server over HTTP, as JSON, and lets its
// settings and its queues change. It goes through a [Source] and knows nothing about STOMP
// or dispatch itself.
//
//	GET    /monitor/health              {"status":"up"}
//	GET    /monitor/snapshot            a [Snapshot]
//	GET    /monitor/queues[?group=g]    the [Queue] list of one group, or of all
//	GET    /monitor/settings            the [Settings] in effect
//	PATCH  /monitor/settings            changes the settings the body names; answers with all
//	PATCH  /monitor/queues?destination=d[&group=g]
//	                                    changes the [QueuePolicy] fields the body names; answers
//	                                    with the whole policy
//	DELETE /monitor/queues?destination=d[&group=g]
//	                                    takes away the policy of the queue, which follows the
//	                                    settings again; answers with the policy then in effect
//	POST   /monitor/queues/purge?destination=d[&group=g]
//	                                    drops the messages waiting in the queue; answers with
//	                                    what it dropped, [Purged], or 404 without a queue
//
// With a token, each request must carry it as a bearer token. Without one, the monitor only
// reads: a request that changes something gets 403. A body, a setting, a policy, a group or
// a destination that is not valid gets 400 and changes nothing.
package monitor
