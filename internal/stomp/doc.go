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
// A [Decoder] reads frames from a stream and [Frame.AppendTo] writes one. Both follow the
// codec of Titan, so a client written for Titan is read here as it is there: header names
// and values are trimmed, only the header names Titan uses are kept, and a frame is at
// most [DefaultMaxFrameSize] bytes unless [NewDecoderSize] sets another limit.
//
// A [Handler] serves a connection of package transport as a session. It answers CONNECT
// with CONNECTED, agrees on heartbeats, sends the receipts a client asks for, and ends the
// session on DISCONNECT. Anything else gets an ERROR frame with one of Titan's error codes,
// after which the connection is closed.
package stomp
