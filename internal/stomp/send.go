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
	"crypto/rand"
	"errors"
	"fmt"
	"strings"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// handleSend answers a SEND frame: it dispatches the body to the subscribers of the
// destination and sends the receipt once the message is queued, not once it is delivered.
func (s *session) handleSend(f Frame) {
	destination, _ := f.Header(HeaderDestination)
	if strings.TrimSpace(destination) == "" {
		s.reject(f, codeInvalidSend, "Wrong send destination id, Id is required.")
		return
	}
	group, _ := f.Header(HeaderGroup)
	contentType, _ := f.Header(HeaderContentType)

	err := s.opts.Gateway.Dispatch(dispatch.Message{
		ID:          newMessageID(),
		Group:       group,
		Destination: destination,
		ContentType: contentType,
		Body:        f.Body,
	})
	if err != nil {
		s.sendFailed(f, err, group, destination)
		return
	}
	s.receipt(f)
}

// sendFailed answers a SEND that Gateway.Dispatch refused with the ERROR frame for err.
func (s *session) sendFailed(f Frame, err error, group, destination string) {
	if strings.TrimSpace(group) == "" {
		group = dispatch.DefaultGroup
	}
	refused := func(code errorCode, reason string) {
		s.reject(f, code, fmt.Sprintf(
			"Dispatcher queue refused the message. group=%s, destination=%s, reason=%s",
			group, destination, reason))
	}

	switch {
	case errors.Is(err, dispatch.ErrInvalidGroup):
		s.reject(f, codeInvalidSend, "Invalid group name: "+group)
	case errors.Is(err, dispatch.ErrInvalidDestination):
		s.reject(f, codeInvalidSend, "Invalid routing key: "+destination)
	case errors.Is(err, dispatch.ErrQueueFull):
		refused(codeQueueFull, "FULL")
	case errors.Is(err, dispatch.ErrMessageTooLarge):
		refused(codeMessageTooLarge, "TOO_LARGE")
	default:
		s.reject(f, codeDispatchFailed, "Failed to dispatch inbound SEND frame.")
	}
}

// newMessageID returns a random version 4 UUID.
func newMessageID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
