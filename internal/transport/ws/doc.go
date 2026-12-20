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

// Package ws serves WebSocket (RFC 6455) on the connections of package transport. It knows
// nothing about STOMP.
//
// A [Handler] is a transport.Handler. It reads the HTTP upgrade request, answers it, and
// passes the upgraded connection to a function as a [Conn]:
//
//	transport.Server --*transport.Conn--> Handler --upgrade--> serve(ctx, *Conn)
//
// A Conn has the methods of transport.Conn. Read returns the payloads of the data frames
// as one stream of bytes, and each Send or TrySend is one message, so a protocol that runs
// on a byte stream runs on it unchanged. Read answers ping and close frames itself, so a
// connection needs no goroutine of its own.
//
// When the server closes first, with 1000 (normal) or with 1001 (going away) when the
// server shuts down, it reads on until the client's close frame and then closes the TCP
// connection, giving up after five seconds. A client that breaks the protocol gets a close
// frame with the reason, and the connection is closed without waiting for an answer.
//
// The server speaks version 13 with no extensions, and picks the subprotocol [Subprotocol]
// when the client offers it.
package ws
