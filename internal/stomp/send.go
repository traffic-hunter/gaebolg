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
	"strings"
	"time"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// fullQueueWait is how long a SEND waits for room in full queues. A queue drains without
// waiting for its subscribers, so most need far less. The session reads nothing meanwhile,
// which slows the sender down.
const fullQueueWait = time.Second

// handleSend answers a SEND frame: it dispatches the body to the subscribers of the
// destination and sends the receipt once the message is queued, not once it is delivered.
// Every SEND gets a message-id, which the receipt or the ERROR frame for it carries, so
// the sender can find its message in the server's log. The receipt of a SEND to a pattern
// also tells how many queues took the message and how many refused it.
func (s *session) handleSend(f Frame) {
	s.sent++
	id := messageID(s.id, time.Now(), s.sent)

	destination, _ := f.Header(HeaderDestination)
	if strings.TrimSpace(destination) == "" {
		s.rejectSend(f, id, codeInvalidSend, "Wrong send destination id, Id is required.")
		return
	}
	group, _ := f.Header(HeaderGroup)
	contentType, _ := f.Header(HeaderContentType)

	fanout, err := s.opts.Gateway.DispatchFanout(dispatch.Message{
		ID:          id,
		Group:       group,
		Destination: destination,
		ContentType: contentType,
		Headers:     senderHeaders(f),
		Body:        f.Body,
	}, fullQueueWait)
	if err != nil {
		s.sendFailed(f, id, err, group, destination)
		return
	}
	if !dispatch.IsPattern(destination) {
		s.receipt(f, Header{HeaderMessageID, id})
		return
	}
	s.receipt(f,
		Header{HeaderMessageID, id},
		Header{HeaderQueued, strconv.Itoa(fanout.Queued)},
		Header{HeaderRefused, strconv.Itoa(fanout.Refused)},
	)
}

// senderHeaders returns the headers of the SEND f that are the sender's own, which STOMP has
// the MESSAGE frames carry too. The others have a meaning in SEND or MESSAGE, or are secret.
func senderHeaders(f Frame) []dispatch.Header {
	var own []dispatch.Header
	for _, h := range f.Headers {
		switch h.Name {
		case HeaderDestination, HeaderGroup, HeaderContentType, HeaderContentLength,
			HeaderReceipt, HeaderTransaction, HeaderMessageID, HeaderSubscription, HeaderAck,
			HeaderLogin, HeaderPasscode:
		default:
			own = append(own, dispatch.Header{Name: string(h.Name), Value: h.Value})
		}
	}
	return own
}

// sendFailed answers a SEND that Gateway.Dispatch refused with the ERROR frame for err.
func (s *session) sendFailed(f Frame, id string, err error, group, destination string) {
	if strings.TrimSpace(group) == "" {
		group = dispatch.DefaultGroup
	}
	refused := func(code errorCode, reason string) {
		s.rejectSend(f, id, code, fmt.Sprintf(
			"Dispatcher queue refused the message. group=%s, destination=%s, reason=%s",
			group, destination, reason))
	}

	switch {
	case errors.Is(err, dispatch.ErrInvalidGroup):
		s.rejectSend(f, id, codeInvalidSend, "Invalid group name: "+group)
	case errors.Is(err, dispatch.ErrInvalidDestination):
		s.rejectSend(f, id, codeInvalidSend, "Invalid routing key: "+destination)
	case errors.Is(err, dispatch.ErrQueueFull):
		refused(codeQueueFull, "FULL")
	case errors.Is(err, dispatch.ErrPaused):
		refused(codeQueuePaused, "PAUSED")
	case errors.Is(err, dispatch.ErrMessageTooLarge):
		refused(codeMessageTooLarge, "TOO_LARGE")
	default:
		s.rejectSend(f, id, codeDispatchFailed, "Failed to dispatch inbound SEND frame.")
	}
}

// rejectSend answers the SEND f, whose message has the id id, with the ERROR frame for
// code and ends the session.
func (s *session) rejectSend(f Frame, id string, code errorCode, detail string) {
	e := code.frame(detail)
	e.Headers = append(e.Headers, Header{HeaderMessageID, id})
	s.rejectWith(f, code, e)
}

// messageID returns the id of the nth message the session with the id session sent at t:
// G-, the session id, t in UTC as yyyyMMddHHmmssSSS, and n, joined by hyphens. The session
// id keeps it unique across sessions and servers, and finds the session's lines in the log.
func messageID(session string, t time.Time, n uint64) string {
	t = t.UTC()
	ms := t.Nanosecond() / int(time.Millisecond)

	b := make([]byte, 0, 2+len(session)+1+17+1+20)
	b = append(b, "G-"...)
	b = append(b, session...)
	b = append(b, '-')
	b = t.AppendFormat(b, "20060102150405")
	b = append(b, byte('0'+ms/100), byte('0'+ms/10%10), byte('0'+ms%10), '-')
	b = strconv.AppendUint(b, n, 10)
	return string(b)
}
