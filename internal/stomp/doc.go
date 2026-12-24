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

// Package stomp speaks STOMP 1.2 with clients: it reads and writes frames and runs the
// session of each connection.
//
// A [Decoder] reads frames from a stream and [Frame.AppendTo] writes one. The decoder trims
// header names and values, and reads a frame of at most [MaxHeaders] headers and of at most
// [DefaultMaxFrameSize] bytes unless [NewDecoderSize] sets another limit.
//
// A [Handler] serves a [Conn] as a session: a connection of package transport, or a
// WebSocket connection that has the same methods. It answers CONNECT with CONNECTED, agrees
// on heartbeats, sends the receipts a client asks for, and ends the session on DISCONNECT.
// SUBSCRIBE and UNSUBSCRIBE add and remove subscriptions on a dispatch.Gateway, SEND
// dispatches a message there, and the Gateway hands each message to the sessions subscribed
// to it as a MESSAGE frame; a session that ends cancels its subscriptions. ACK and NACK are
// checked and answered, and BEGIN, COMMIT and ABORT only keep track of transaction ids,
// since every delivery is a single attempt. A frame the session cannot accept gets an ERROR
// frame whose message header starts with a numbered error code, after which the connection
// is closed.
//
// The MESSAGE frames for a SEND carry the headers its sender made up, those that mean nothing
// in a SEND or MESSAGE frame.
//
// Every SEND gets a message-id: G-, the session id from CONNECTED, the time in UTC as
// yyyyMMddHHmmssSSS, and the number of the SEND in its session. The MESSAGE frames, the
// receipt and any ERROR frame for that SEND carry it, and the session logs under its id.
//
// A destination with a * or ** segment is a pattern. A SUBSCRIBE to a pattern gets the
// messages of every destination it matches, each MESSAGE frame naming its own destination.
// A SEND to a pattern reaches every destination that has a queue and matches it; its
// receipt carries queued and refused headers, the number of queues that took the message
// and that refused it.
//
// A SEND waits up to a second for room in a full queue. A message that only full or paused
// queues refuse is dropped: it gets no receipt, and the client stays connected.
package stomp
