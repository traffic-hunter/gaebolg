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
//
// A message that only full or paused queues refuse is dropped. The client did nothing wrong,
// so it stays connected, which rules out an ERROR frame. It gets no receipt either, since a
// client reads one as success.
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

// sendFailed answers a SEND that the Gateway refused with err: with an ERROR frame, unless
// the refusal passes by itself.
func (s *session) sendFailed(f Frame, id string, err error, group, destination string) {
	if strings.TrimSpace(group) == "" {
		group = dispatch.DefaultGroup
	}

	switch {
	case errors.Is(err, dispatch.ErrQueueFull):
		s.drop(id, group, destination, "queue full")
	case errors.Is(err, dispatch.ErrPaused):
		s.drop(id, group, destination, "queue paused")
	case errors.Is(err, dispatch.ErrInvalidGroup):
		s.rejectSend(f, id, codeInvalidSend, "Invalid group name: "+group)
	case errors.Is(err, dispatch.ErrInvalidDestination):
		s.rejectSend(f, id, codeInvalidSend, "Invalid routing key: "+destination)
	case errors.Is(err, dispatch.ErrMessageTooLarge):
		s.rejectSend(f, id, codeMessageTooLarge, fmt.Sprintf(
			"Dispatcher queue refused the message. group=%s, destination=%s, reason=TOO_LARGE",
			group, destination))
	default:
		s.rejectSend(f, id, codeDispatchFailed, "Failed to dispatch inbound SEND frame.")
	}
}

// dropWarningInterval is the least time between two warnings of a session about messages it
// dropped, so a full queue does not fill the log.
const dropWarningInterval = 10 * time.Second

// dropWarning counts the messages a session dropped since it last warned of them.
type dropWarning struct {
	count  int
	last   time.Time // of the last warning
	latest []any     // log attributes of the last message dropped
}

// add counts a message dropped at now. It returns how many to warn of now, or 0 when the
// last warning is too recent.
func (d *dropWarning) add(now time.Time) int {
	d.count++
	if !d.last.IsZero() && now.Sub(d.last) < dropWarningInterval {
		return 0
	}
	n := d.count
	d.count, d.last = 0, now
	return n
}

// drop logs that the message with the id id reached no queue, for a reason that passes.
func (s *session) drop(id, group, destination, reason string) {
	s.drops.latest = []any{"group", group, "destination", destination, "reason", reason}
	s.log.Debug("dropped a message", append([]any{"message-id", id}, s.drops.latest...)...)
	if n := s.drops.add(time.Now()); n > 0 {
		s.logDropped(n)
	}
}

// warnDropped warns of the messages dropped since the last warning, as the session ends.
func (s *session) warnDropped() {
	if s.drops.count > 0 {
		s.logDropped(s.drops.count)
	}
}

// logDropped warns of n messages. It names the destination of the last one.
func (s *session) logDropped(n int) {
	s.log.Warn("dropped messages from the client", append([]any{"messages", n}, s.drops.latest...)...)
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
