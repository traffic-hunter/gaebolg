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

package ws

import (
	"bufio"
	"encoding/binary"
	"io"
	"unicode/utf8"
)

var errInvalidUTF8 = &closeError{closeInvalidPayload, "a text message is not valid UTF-8"}

// reader reads the payloads of the data frames a client sends as one stream of bytes,
// with no mark where a message ends. It answers control frames as it meets them.
type reader struct {
	r *bufio.Reader

	// control answers a ping or a close frame. It runs on the goroutine that reads.
	control func(op opcode, payload []byte)

	h          header // the data frame being read
	remaining  int64  // bytes of its payload not yet read
	pos        int    // position in the masking key
	fragmented bool   // the message has more frames to come
	text       bool   // the message is a text message
	utf8       utf8Checker
	err        error // once set, every Read returns it
}

// Read reads payload bytes. It returns io.EOF after the client's close frame, and a
// *closeError when the client breaks the protocol.
func (r *reader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	for r.remaining == 0 {
		if err := r.next(); err != nil {
			r.err = err
			return 0, err
		}
	}

	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.pos = unmask(r.h.mask, r.pos, p[:n])
	r.remaining -= int64(n)

	if r.text && !r.utf8.write(p[:n]) {
		r.err = errInvalidUTF8
		return 0, r.err
	}
	if r.remaining == 0 {
		if err := r.endFrame(); err != nil {
			r.err = err
			return 0, err
		}
	}
	if err != nil {
		r.err = noEOF(err)
		return n, r.err
	}
	return n, nil
}

// next reads frames up to the next data frame and makes it the one being read.
func (r *reader) next() error {
	h, err := readHeader(r.r)
	if err != nil {
		return err
	}
	if !h.masked {
		return protocolError("a client frame is not masked")
	}
	if h.op.control() {
		return r.readControl(h)
	}

	switch {
	case h.op == opContinuation && !r.fragmented:
		return protocolError("a continuation frame has no message to continue")
	case h.op != opContinuation && r.fragmented:
		return protocolError("a new message began before the last one ended")
	}
	if h.op != opContinuation {
		r.text = h.op == opText
		r.utf8 = utf8Checker{}
	}
	r.fragmented = !h.fin
	r.h, r.remaining, r.pos = h, h.length, 0

	if h.length == 0 {
		return r.endFrame()
	}
	return nil
}

// endFrame checks the end of a message once the last byte of a frame is read.
func (r *reader) endFrame() error {
	if r.h.fin && r.text && !r.utf8.complete() {
		return errInvalidUTF8
	}
	return nil
}

// readControl reads the payload of a control frame and hands it to control. It returns
// io.EOF after a close frame, since the client sends nothing after it.
func (r *reader) readControl(h header) error {
	payload := make([]byte, h.length)
	if _, err := io.ReadFull(r.r, payload); err != nil {
		return noEOF(err)
	}
	unmask(h.mask, 0, payload)

	switch h.op {
	case opClose:
		if err := checkClose(payload); err != nil {
			return err
		}
		r.control(opClose, payload)
		return io.EOF
	case opPing:
		r.control(opPing, payload)
	}
	return nil
}

// checkClose checks the payload of a close frame: empty, or a status code and a UTF-8
// reason (RFC 6455, section 5.5.1).
func checkClose(payload []byte) error {
	switch len(payload) {
	case 0:
		return nil
	case 1:
		return protocolError("a close frame carries a single byte")
	}
	code := binary.BigEndian.Uint16(payload)
	if !validCloseCode(code) {
		return protocolError("close status code %d may not be sent", code)
	}
	if !utf8.Valid(payload[2:]) {
		return &closeError{closeInvalidPayload, "the reason of a close frame is not valid UTF-8"}
	}
	return nil
}

// validCloseCode reports whether a peer may send code in a close frame. 1004 to 1006 and
// 1015 are reserved for reporting a closure without a close frame.
func validCloseCode(code uint16) bool {
	switch {
	case code >= 1000 && code <= 1003, code >= 1007 && code <= 1014:
		return true
	case code >= 3000 && code <= 4999:
		return true
	}
	return false
}
