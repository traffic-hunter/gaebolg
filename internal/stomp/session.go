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
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

// session is the state of one client connection. Only the goroutine that runs
// Handler.ServeConn reads and writes it, so it has no lock.
type session struct {
	opts   *Options
	counts *counters // of the Handler
	c      Conn
	d      *Decoder
	id     string // names the session in its log lines, CONNECTED and message-ids
	log    *slog.Logger
	sent   uint64 // SEND frames read so far; numbers the message-ids
	drops  dropWarning

	connected    bool          // CONNECT was accepted
	closed       bool          // the session is over and the read loop must stop
	receiveEvery time.Duration // how often the client must send something; zero means no check
	ping         *pinger       // sends heartbeats to the client; nil when they are off

	subs map[string]*subscription // by the id the client gave each one
	txs  map[string]struct{}      // ids of the transactions begun and not yet ended
}

// run reads frames until the session ends. It returns nil when the session ended in a way
// the protocol describes, and the read error otherwise.
func (s *session) run() error {
	if s.opts.ConnectTimeout > 0 {
		if err := s.c.SetReadDeadline(time.Now().Add(s.opts.ConnectTimeout)); err != nil {
			return err
		}
	}

	for !s.closed {
		if s.receiveEvery > 0 {
			// Every frame and heartbeat moves the deadline, so only a client that stays
			// silent for twice the agreed interval runs into it.
			if err := s.c.SetReadDeadline(time.Now().Add(2 * s.receiveEvery)); err != nil {
				return err
			}
		}

		f, err := s.d.ReadFrame()
		if err != nil {
			return s.readFailed(err)
		}
		if f.Command != Heartbeat {
			s.handle(f)
		}
	}
	return nil
}

// readFailed answers an error from the decoder. A broken frame and a missed CONNECT get an
// ERROR frame; a client that left or went silent gets nothing.
func (s *session) readFailed(err error) error {
	switch {
	case errors.Is(err, io.EOF):
		return nil
	case errors.Is(err, ErrFrameTooLarge):
		s.reject(Frame{}, codeFrameTooLarge,
			fmt.Sprintf("A frame can be at most %d bytes.", s.opts.MaxFrameSize))
		return nil
	case errors.Is(err, ErrTooManyHeaders):
		s.reject(Frame{}, codeFrameTooLarge, fmt.Sprintf("A frame can have at most %d headers.", MaxHeaders))
		return nil
	case errors.Is(err, ErrInvalidFrame):
		s.reject(Frame{}, codeInvalidFrame, "The frame could not be parsed.")
		return nil
	case errors.Is(err, os.ErrDeadlineExceeded) && !s.connected:
		s.reject(Frame{}, codeConnectTimeout,
			fmt.Sprintf("CONNECT was not received within %d ms.", s.opts.ConnectTimeout.Milliseconds()))
		return nil
	case errors.Is(err, os.ErrDeadlineExceeded):
		return fmt.Errorf("stomp: nothing from the client for %v: %w", 2*s.receiveEvery, err)
	}
	return err
}

func (s *session) handle(f Frame) {
	if !s.connected {
		if f.Command != Connect && f.Command != Stomp {
			s.reject(f, codeNotConnected, "CONNECT must be the first frame.")
			return
		}
		s.connect(f)
		return
	}

	switch f.Command {
	case Connect, Stomp:
		s.reject(f, codeAlreadyConnected, "CONNECT was already accepted on this connection.")
	case Disconnect:
		s.receipt(f)
		s.close()
	case Subscribe:
		s.subscribe(f)
	case Unsubscribe:
		s.unsubscribe(f)
	case Send:
		s.handleSend(f)
	case Ack, Nack:
		s.ack(f)
	case Begin:
		s.begin(f)
	case Commit, Abort:
		s.endTransaction(f)
	default:
		s.reject(f, codeInvalidFrame, "A client cannot send "+string(f.Command)+".")
	}
}

// connect answers a CONNECT or STOMP frame: it checks the version and the login, agrees on
// heartbeats, and sends CONNECTED.
func (s *session) connect(f Frame) {
	// A client that names no version speaks 1.0.
	accept, ok := f.Header(HeaderAcceptVersion)
	if !ok {
		accept = "1.0"
	}
	if !acceptsVersion(accept) {
		e := codeUnsupportedVersion.frame(
			fmt.Sprintf("Server speaks STOMP %s, client accepts %s", version, accept))
		e.Headers = append(e.Headers, Header{HeaderVersion, version})
		s.rejectWith(f, codeUnsupportedVersion, e)
		return
	}

	// A missing header counts as an empty value.
	login, _ := f.Header(HeaderLogin)
	passcode, _ := f.Header(HeaderPasscode)
	if s.opts.Authenticate != nil && !s.opts.Authenticate(login, passcode) {
		// Anyone can send a login, so a long one is cut short in the log.
		s.log = s.log.With("login", fmt.Sprintf("%.64s", login))
		s.reject(f, codeAuthenticationFailed, "The login or passcode is wrong.")
		return
	}

	// A client that sends no heart-beat header neither sends heartbeats nor wants them.
	var clientSend, clientReceive time.Duration
	if value, ok := f.Header(HeaderHeartBeat); ok {
		var err error
		clientSend, clientReceive, err = parseHeartbeat(value)
		if err != nil {
			s.reject(f, codeInvalidFrame, "The heart-beat header must be two numbers of milliseconds.")
			return
		}
	}
	sendEvery := heartbeatInterval(s.opts.HeartbeatSend, clientReceive)
	s.receiveEvery = heartbeatInterval(clientSend, s.opts.HeartbeatReceive)

	if s.receiveEvery == 0 {
		// Take away the deadline that waited for CONNECT. With heartbeats the read loop
		// replaces it before every frame.
		if err := s.c.SetReadDeadline(time.Time{}); err != nil {
			s.closed = true
			return
		}
	}

	s.connected = true
	s.counts.sessions.Add(1)
	s.send(Frame{Command: Connected, Headers: []Header{
		{HeaderSession, s.id},
		{HeaderVersion, version},
		{HeaderServer, s.opts.ServerName},
		{HeaderHeartBeat, formatHeartbeat(s.opts.HeartbeatSend, s.opts.HeartbeatReceive)},
	}})
	if sendEvery > 0 {
		s.ping = startPinger(s.c, sendEvery)
	}
	s.log.Debug("accepted CONNECT", "heart-beat send", sendEvery, "heart-beat receive", s.receiveEvery)

	s.receipt(f)
}

// acceptsVersion reports whether the server's version is in the value of an accept-version
// header, which lists every version the client speaks, such as "1.0,1.1,1.2".
func acceptsVersion(accept string) bool {
	for v := range strings.SplitSeq(accept, ",") {
		if strings.TrimSpace(v) == version {
			return true
		}
	}
	return false
}

// receipt sends the RECEIPT frame that f asks for, if it asks for one, with the given
// headers after its receipt-id.
func (s *session) receipt(f Frame, headers ...Header) {
	if id, ok := f.Header(HeaderReceipt); ok {
		s.send(Frame{Command: Receipt, Headers: append([]Header{{HeaderReceiptID, id}}, headers...)})
	}
}

// reject answers f with the ERROR frame for code and ends the session.
func (s *session) reject(f Frame, code errorCode, detail string) {
	s.rejectWith(f, code, code.frame(detail))
}

// rejectWith answers f with the ERROR frame e for code and ends the session. In STOMP an
// ERROR frame is always the last frame on its connection.
func (s *session) rejectWith(f Frame, code errorCode, e Frame) {
	if id, ok := f.Header(HeaderReceipt); ok {
		e.Headers = append(e.Headers, Header{HeaderReceiptID, id})
	}
	message, _ := e.Header(HeaderMessage)
	attrs := []any{"command", f.Command, "error", message, "detail", string(e.Body)}
	if id, ok := e.Header(HeaderMessageID); ok {
		attrs = append(attrs, "message-id", id)
	}
	s.log.Warn("rejected the client; closing the connection", attrs...)

	s.counts.errorSent(code)
	s.send(e)
	s.close()
}

// send queues f for writing. Replies go out even when the queue is over its high
// watermark, because the client is waiting for them.
func (s *session) send(f Frame) {
	if err := s.c.Send(f.AppendTo(nil)); err != nil {
		// The connection is already closing, so there is nobody to talk to.
		s.closed = true
	}
}

// close ends the session after the frames queued so far are written. It waits for that,
// because the server drops the queue as soon as Serve returns. The subscriptions end
// first: the client may take a while to close its side.
func (s *session) close() {
	s.closed = true
	s.c.CloseAfterFlush()
	s.unsubscribeAll()

	select {
	case <-s.c.Done():
	case <-time.After(closeWait):
	}
}
