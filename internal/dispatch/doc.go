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

// Package dispatch delivers each message to the clients subscribed to its destination. It
// does not import package transport, and transport does not import it.
//
// A [Gateway] holds the subscriptions. Package stomp subscribes each client with a
// [Subscriber] of its own and dispatches what clients send, so dispatch never sees a frame
// or a connection.
//
// Each destination in a group that has subscribers gets a queue and a goroutine of its
// own. [Gateway.Dispatch] puts a message on that queue and returns, and the goroutine
// hands the messages in order to every subscriber:
//
//	stomp (SEND)
//	   |
//	   | Gateway.Dispatch(Message)
//	   v
//	Gateway ---- (group, destination) ----> queue --- goroutine --+--> Subscriber.Deliver
//	                                                              +--> Subscriber.Deliver
//	                                                              +--> ...
//
// The first [Gateway.Subscribe] to a destination starts its queue, and the last
// [Subscription.Cancel] stops it. A message sent to a destination nobody subscribed to is
// dropped. [Gateway.Close] stops every queue and waits for their goroutines; the server
// calls it before it closes the connections.
//
// A destination takes the limits of [Options] until [Gateway.SetPolicy] gives it a
// [Policy] of its own, which can also pause it: a paused destination refuses every
// message, and its queue still delivers what it holds. The policy outlives the queue, and
// stays until [Gateway.ResetPolicy]. [Gateway.Purge] drops what a queue holds.
package dispatch
