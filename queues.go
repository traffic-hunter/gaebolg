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

package gaebolg

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// ErrNoQueue is returned by [Server.PurgeQueue] for a destination that has no queue: it
// has no subscribers, or only patterns match it and it is not in use.
var ErrNoQueue = errors.New("gaebolg: the destination has no queue")

// QueuePolicy is how the queue of one destination in one group takes messages. A
// destination follows the queue limits of the [Settings] until [Server.UpdateQueue] gives
// it a policy of its own, and keeps that policy until [Server.ResetQueue], even while it
// has no subscribers. Its limits read as those of Settings.
type QueuePolicy struct {
	// Paused drops every message sent to the destination. The client stays connected but
	// gets no receipt. What the queue holds is still delivered.
	Paused             bool
	MaxPendingBytes    int
	ResumePendingBytes int
}

// UpdateQueue calls change with the policy in effect for destination in group, gives the
// destination the policy change leaves as its own, and returns it with its defaults
// filled in. An empty group is the default group. If the policy is not valid, it changes
// nothing and returns the policy in effect with the error; an invalid group or
// destination is an error too.
//
// The queue of the destination, if it has one, takes the new policy at once, so a lower
// limit can leave it full. When change moves MaxPendingBytes but leaves
// ResumePendingBytes as it was, ResumePendingBytes goes back to its default. Every update
// that changes something is logged as a warning.
func (s *Server) UpdateQueue(group, destination string, change func(*QueuePolicy)) (QueuePolicy, error) {
	return s.updateQueue(group, destination, change)
}

// updateQueue is UpdateQueue, with attrs added to the warning that logs the change.
func (s *Server) updateQueue(group, destination string, change func(*QueuePolicy), attrs ...any) (QueuePolicy, error) {
	var before QueuePolicy
	var refused error
	old, now, err := s.gateway.SetPolicy(group, destination, func(p *dispatch.Policy) error {
		before = QueuePolicy(*p)
		next := before
		change(&next)
		if next.MaxPendingBytes != before.MaxPendingBytes && next.ResumePendingBytes == before.ResumePendingBytes {
			next.ResumePendingBytes = 0
		}
		if refused = checkQueue(next.MaxPendingBytes, next.ResumePendingBytes); refused != nil {
			return refused
		}
		*p = dispatch.Policy(next)
		return nil
	})
	if refused != nil {
		return before, refused
	}
	if err != nil {
		return QueuePolicy{}, err
	}
	logQueue(s.log, "queue changed", group, destination, QueuePolicy(old), QueuePolicy(now), attrs)
	return QueuePolicy(now), nil
}

// ResetQueue takes away the policy of destination in group, which then follows the
// Settings again: its queue, if it has one, is resumed and takes the queue limits of the
// settings at once. It returns the policy then in effect. A reset that changes something
// is logged as a warning.
func (s *Server) ResetQueue(group, destination string) (QueuePolicy, error) {
	return s.resetQueue(group, destination)
}

// resetQueue is ResetQueue, with attrs added to the warning that logs the change.
func (s *Server) resetQueue(group, destination string, attrs ...any) (QueuePolicy, error) {
	old, now, err := s.gateway.ResetPolicy(group, destination)
	if err != nil {
		return QueuePolicy{}, err
	}
	logQueue(s.log, "queue reset", group, destination, QueuePolicy(old), QueuePolicy(now), attrs)
	return QueuePolicy(now), nil
}

// PurgeQueue drops the messages waiting in the queue of destination in group, and
// returns how many it dropped and their body bytes. A message the queue is already
// delivering is still delivered. It returns ErrNoQueue for a destination without
// subscribers. Each purge is logged as a warning.
func (s *Server) PurgeQueue(group, destination string) (messages, bytes int, err error) {
	return s.purgeQueue(group, destination)
}

// purgeQueue is PurgeQueue, with attrs added to the warning that logs the purge.
func (s *Server) purgeQueue(group, destination string, attrs ...any) (messages, bytes int, err error) {
	messages, bytes, err = s.gateway.Purge(group, destination)
	if errors.Is(err, dispatch.ErrNoQueue) {
		return 0, 0, ErrNoQueue
	}
	if err != nil {
		return 0, 0, err
	}
	attrs = append(attrs, "group", groupName(group), "destination", destination, "messages", messages, "bytes", bytes)
	s.log.Warn("queue purged", attrs...)
	return messages, bytes, nil
}

// groupName returns the name group is known by: an empty one is the default group.
func groupName(group string) string {
	if strings.TrimSpace(group) == "" {
		return dispatch.DefaultGroup
	}
	return group
}

// logQueue logs the policy fields that differ between old and now, as one warning with msg
// that starts with attrs and then names the destination.
func logQueue(log *slog.Logger, msg, group, destination string, old, now QueuePolicy, attrs []any) {
	var changes []any
	add := func(name string, a, b any) {
		if a != b {
			changes = append(changes, name, fmt.Sprintf("%v -> %v", a, b))
		}
	}
	add("Paused", old.Paused, now.Paused)
	add("MaxPendingBytes", old.MaxPendingBytes, now.MaxPendingBytes)
	add("ResumePendingBytes", old.ResumePendingBytes, now.ResumePendingBytes)
	if len(changes) > 0 {
		attrs = append(attrs, "group", groupName(group), "destination", destination)
		log.Warn(msg, append(attrs, changes...)...)
	}
}
