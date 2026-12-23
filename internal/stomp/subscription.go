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

package stomp

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// subscription is one SUBSCRIBE of a client. It is the dispatch.Subscriber that turns each
// message into a MESSAGE frame for that client.
type subscription struct {
	id  string // the id header of the SUBSCRIBE frame
	c   Conn
	ack bool // the client is to acknowledge each message
	sub *dispatch.Subscription
}

// Deliver queues the MESSAGE frame for m. It runs on a goroutine of the Gateway, not the
// session's. A client whose queue is over its high watermark misses m.
func (s *subscription) Deliver(m dispatch.Message) bool {
	headers := make([]Header, 0, 7+len(m.Headers))
	headers = append(headers,
		Header{HeaderDestination, m.Destination},
		Header{HeaderSubscription, s.id},
		Header{HeaderMessageID, m.ID},
	)
	if s.ack {
		// The id the ACK or NACK for m is to name.
		headers = append(headers, Header{HeaderAck, m.ID})
	}
	if m.Group != dispatch.DefaultGroup {
		headers = append(headers, Header{HeaderGroup, m.Group})
	}
	if m.ContentType != "" {
		headers = append(headers, Header{HeaderContentType, m.ContentType})
	}
	if len(m.Body) > 0 {
		headers = append(headers, Header{HeaderContentLength, strconv.Itoa(len(m.Body))})
	}
	for _, h := range m.Headers {
		headers = append(headers, Header{HeaderName(h.Name), h.Value})
	}

	f := Frame{Command: Message, Headers: headers, Body: m.Body}
	return s.c.TrySend(f.AppendTo(nil))
}

// subscribe answers a SUBSCRIBE frame. The ack header only decides whether messages carry an
// id to acknowledge: every delivery is a single attempt, so nothing waits for an ACK.
func (s *session) subscribe(f Frame) {
	id, hasID := f.Header(HeaderID)
	destination, hasDestination := f.Header(HeaderDestination)
	if !hasID || !hasDestination {
		if !hasDestination {
			destination = "null"
		}
		s.reject(f, codeInvalidSubscribe, "Failed to subscribe destination = "+destination)
		return
	}
	if len(s.subs) >= s.opts.MaxSubscriptions {
		s.reject(f, codeTooManySubscriptions,
			fmt.Sprintf("A client can hold at most %d subscriptions", s.opts.MaxSubscriptions))
		return
	}
	// The id comes before the names: the Gateway checks the names as it subscribes, and a
	// duplicate must not get a message even for a moment.
	if _, ok := s.subs[id]; ok {
		s.reject(f, codeDuplicateSubscription, "Subscription id "+id+" is already in use")
		return
	}

	group, _ := f.Header(HeaderGroup)
	ack, _ := f.Header(HeaderAck)
	sub := &subscription{id: id, c: s.c, ack: ack == "client" || ack == "client-individual"}
	var err error
	sub.sub, err = s.opts.Gateway.Subscribe(group, destination, sub)
	if err != nil {
		s.reject(f, codeInvalidSubscribe, subscribeFailure(err, group, destination))
		return
	}

	if s.subs == nil {
		s.subs = make(map[string]*subscription)
	}
	s.subs[id] = sub
	s.counts.subscriptions.Add(1)
	s.receipt(f)
}

// subscribeFailure is the detail of the ERROR frame for an error from Gateway.Subscribe.
func subscribeFailure(err error, group, destination string) string {
	switch {
	case errors.Is(err, dispatch.ErrInvalidGroup):
		return "Invalid group name: " + group
	case errors.Is(err, dispatch.ErrInvalidDestination):
		return "Invalid routing key: " + destination
	case errors.Is(err, dispatch.ErrClosed):
		return "The server is shutting down."
	}
	return err.Error()
}

// unsubscribe answers an UNSUBSCRIBE frame.
func (s *session) unsubscribe(f Frame) {
	id, ok := f.Header(HeaderID)
	if !ok {
		s.reject(f, codeInvalidUnsubscribe, "Wrong unsubscribe id, Id is required.")
		return
	}
	sub, ok := s.subs[id]
	if !ok {
		s.reject(f, codeUnknownSubscription, "No subscription with id "+id)
		return
	}

	sub.sub.Cancel()
	delete(s.subs, id)
	s.counts.subscriptions.Add(-1)
	s.receipt(f)
}

// unsubscribeAll cancels every subscription of the session. The session calls it as it
// ends, however it ends, so it may run twice.
func (s *session) unsubscribeAll() {
	for _, sub := range s.subs {
		sub.sub.Cancel()
	}
	s.counts.subscriptions.Add(-int64(len(s.subs)))
	s.subs = nil
}
