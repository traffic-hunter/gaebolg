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
	"fmt"
	"io"
)

// opcode is the kind of a frame (RFC 6455, section 5.2).
type opcode byte

const (
	opContinuation opcode = 0x0
	opText         opcode = 0x1
	opBinary       opcode = 0x2
	opClose        opcode = 0x8
	opPing         opcode = 0x9
	opPong         opcode = 0xA
)

// control reports whether op is a close, ping or pong frame.
func (op opcode) control() bool {
	return op&0x8 != 0
}

// Status codes of a close frame (RFC 6455, section 7.4.1).
const (
	closeNormal         = 1000
	closeGoingAway      = 1001
	closeProtocolError  = 1002
	closeInvalidPayload = 1007
)

// maxControlPayload is the largest payload a close, ping or pong frame may carry.
const maxControlPayload = 125

// maxHeaderSize is the longest frame header the server writes: two bytes and an eight-byte
// length. Server frames are not masked.
const maxHeaderSize = 10

// header is the part of a frame before its payload.
type header struct {
	fin    bool
	op     opcode
	masked bool
	mask   [4]byte
	length int64
}

// closeError is a broken rule of the protocol. The connection is closed with its code.
type closeError struct {
	code uint16
	text string
}

func (e *closeError) Error() string {
	return "ws: " + e.text
}

func protocolError(format string, args ...any) error {
	return &closeError{closeProtocolError, fmt.Sprintf(format, args...)}
}

// readHeader reads one frame header and checks the rules that do not depend on the frames
// before it. It returns io.EOF only when r ends before the first byte.
func readHeader(r *bufio.Reader) (header, error) {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:2]); err != nil {
		return header{}, err
	}

	h := header{
		fin:    b[0]&0x80 != 0,
		op:     opcode(b[0] & 0x0F),
		masked: b[1]&0x80 != 0,
	}
	if b[0]&0x70 != 0 {
		return header{}, protocolError("reserved bits are set, and no extension was agreed")
	}
	switch h.op {
	case opContinuation, opText, opBinary, opClose, opPing, opPong:
	default:
		return header{}, protocolError("unknown opcode %#x", byte(h.op))
	}

	switch n := b[1] & 0x7F; n {
	case 126:
		if _, err := io.ReadFull(r, b[:2]); err != nil {
			return header{}, noEOF(err)
		}
		h.length = int64(binary.BigEndian.Uint16(b[:2]))
		if h.length < 126 {
			return header{}, protocolError("length %d is not in its shortest form", h.length)
		}
	case 127:
		if _, err := io.ReadFull(r, b[:8]); err != nil {
			return header{}, noEOF(err)
		}
		u := binary.BigEndian.Uint64(b[:8])
		if u>>63 != 0 {
			return header{}, protocolError("the most significant bit of the length is set")
		}
		if u <= 0xFFFF {
			return header{}, protocolError("length %d is not in its shortest form", u)
		}
		h.length = int64(u)
	default:
		h.length = int64(n)
	}

	if h.op.control() {
		if !h.fin {
			return header{}, protocolError("a control frame is fragmented")
		}
		if h.length > maxControlPayload {
			return header{}, protocolError("a control frame carries %d bytes, more than %d", h.length, maxControlPayload)
		}
	}

	if h.masked {
		if _, err := io.ReadFull(r, h.mask[:]); err != nil {
			return header{}, noEOF(err)
		}
	}
	return h, nil
}

// noEOF turns an io.EOF inside a frame into io.ErrUnexpectedEOF.
func noEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// appendHeader appends the header of an unmasked, final frame of op with an n-byte payload.
func appendHeader(dst []byte, op opcode, n int) []byte {
	dst = append(dst, 0x80|byte(op))
	switch {
	case n < 126:
		return append(dst, byte(n))
	case n <= 0xFFFF:
		return binary.BigEndian.AppendUint16(append(dst, 126), uint16(n))
	}
	return binary.BigEndian.AppendUint64(append(dst, 127), uint64(n))
}

// unmask XORs b with key, starting at position pos of the payload, and returns the
// position after b.
func unmask(key [4]byte, pos int, b []byte) int {
	for i := range b {
		b[i] ^= key[(pos+i)&3]
	}
	return (pos + len(b)) & 3
}
