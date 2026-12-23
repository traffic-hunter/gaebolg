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

// Package transport accepts network connections and moves bytes in and out of them. It
// knows nothing about STOMP.
//
// A [Server] takes connections from a listener and runs its [Handler] for each one in a
// goroutine of its own. When [Options.TLSConfig] is set, the TLS handshake is done before
// the handler runs.
//
// The handler reads from its [Conn] directly. What it sends is put on a queue and written
// by a second goroutine, so a slow client does not hold up the one that sends.
// [Conn.TrySend] refuses new data from when the queue reaches the high watermark until it
// falls back to the low one, and [Conn.Send] queues it anyway.
//
// [Conn.CloseAfterFlush] writes out what is queued, then shuts down the writing side and
// reads until the client closes its own, for at most [Options.LingerTimeout], before it
// closes the connection. Closing a socket that has unread input resets the connection, and
// the client could lose the last bytes it was sent, such as the error that ended the
// session.
//
// [Server.Shutdown] stops accepting, writes out what is queued and waits for the handlers
// to return.
package transport
