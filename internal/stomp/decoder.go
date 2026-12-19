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
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// DefaultMaxFrameSize is the frame size limit of a Decoder made by NewDecoder.
const DefaultMaxFrameSize = 64 << 10

// ErrInvalidFrame reports bytes that do not make a STOMP frame.
var ErrInvalidFrame = errors.New("stomp: invalid frame")

// ErrFrameTooLarge reports a frame longer than the decoder accepts.
var ErrFrameTooLarge = errors.New("stomp: frame too large")

// knownHeaders holds the header names the decoder keeps. They are the ones Titan uses.
var knownHeaders = map[string]bool{
	"accept-version": true,
	"host":           true,
	"login":          true,
	"passcode":       true,
	"heart-beat":     true,
	"version":        true,
	"session":        true,
	"server":         true,
	"destination":    true,
	"id":             true,
	"ack":            true,
	"transaction":    true,
	"receipt":        true,
	"message-id":     true,
	"subscription":   true,
	"receipt-id":     true,
	"message":        true,
	"content-length": true,
	"content-type":   true,
	"group":          true,
}

// Decoder reads STOMP frames from a stream.
type Decoder struct {
	r *bufio.Reader

	max  int // max is the largest frame in bytes, not counting the NUL that ends it.
	left int // left is how many more bytes the frame being read may have.
}

// NewDecoder returns a Decoder that reads from r and accepts frames of up to
// DefaultMaxFrameSize bytes.
func NewDecoder(r io.Reader) *Decoder {
	return NewDecoderSize(r, DefaultMaxFrameSize)
}

// NewDecoderSize returns a Decoder that reads from r and accepts frames of up to maxFrameSize
// bytes. The size counts everything up to the NUL that ends the frame.
func NewDecoderSize(r io.Reader, maxFrameSize int) *Decoder {
	return &Decoder{r: bufio.NewReader(r), max: maxFrameSize}
}

// ReadFrame reads the next frame. It waits until a whole frame has arrived.
//
// It returns io.EOF when the stream ends between frames and io.ErrUnexpectedEOF when it ends
// inside one. Bytes that do not make a frame give an error that wraps ErrInvalidFrame.
func (d *Decoder) ReadFrame() (Frame, error) {
	if _, err := d.r.Peek(1); err != nil {
		return Frame{}, err
	}

	d.left = d.max

	f, err := d.readFrame()
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return f, err
}

func (d *Decoder) readFrame() (Frame, error) {
	line, err := d.readLine()
	if err != nil {
		return Frame{}, err
	}
	if line == "" {
		return Frame{Command: Heartbeat}, nil
	}

	cmd := Command(strings.ToUpper(line))
	if !cmd.valid() {
		return Frame{}, fmt.Errorf("%w: unknown command %q", ErrInvalidFrame, line)
	}
	f := Frame{Command: cmd}

	unescape := f.Command != Connect && f.Command != Connected
	contentLength := -1
	for {
		header, err := d.readLine()
		if err != nil {
			return Frame{}, err
		}
		if header == "" {
			break
		}

		name, value, found := strings.Cut(header, ":")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !found {
			return Frame{}, fmt.Errorf("%w: invalid header %q", ErrInvalidFrame, header)
		}
		if unescape {
			name, err = unescapeHeader(name)
			if err != nil {
				return Frame{}, fmt.Errorf("%w: %v", ErrInvalidFrame, err)
			}

			value, err = unescapeHeader(value)
			if err != nil {
				return Frame{}, fmt.Errorf("%w: %v", ErrInvalidFrame, err)
			}
		}
		if !knownHeaders[name] {
			continue
		}
		if _, seen := f.Header(name); seen {
			continue
		}

		if name == "content-length" {
			contentLength, err = strconv.Atoi(value)
			if err != nil || contentLength < 0 {
				return Frame{}, fmt.Errorf("%w: content-length %q", ErrInvalidFrame, value)
			}
		}

		f.Headers = append(f.Headers, Header{name, value})
	}

	if contentLength >= 0 {
		if contentLength > d.left {
			return Frame{}, fmt.Errorf("%w: limit is %d bytes", ErrFrameTooLarge, d.max)
		}
		body := make([]byte, contentLength)
		_, err := io.ReadFull(d.r, body)
		if err != nil {
			return Frame{}, err
		}

		// A NUL ends the frame even when the body is counted, so it is read here and not
		// left for the next frame.
		res, err := d.r.ReadByte()
		if err != nil {
			return Frame{}, err
		}
		if res != 0 {
			return Frame{}, fmt.Errorf("%w: no NUL after a body of %d bytes", ErrInvalidFrame, contentLength)
		}

		f.Body = body
		return f, nil
	}

	body, err := d.readUntil(0)
	if err != nil {
		return Frame{}, err
	}
	f.Body = body

	return f, nil
}

// readUntil reads up to delim and returns the bytes before it. Each of those bytes is taken
// from what the frame has left, so a frame without delim cannot grow past the limit.
func (d *Decoder) readUntil(delim byte) ([]byte, error) {
	var buf []byte
	for {
		b, err := d.r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == delim {
			return buf, nil
		}
		if d.left <= 0 {
			return nil, fmt.Errorf("%w: limit is %d bytes", ErrFrameTooLarge, d.max)
		}

		d.left--
		buf = append(buf, b)
	}
}

// readLine reads up to the next line feed and returns the line without it.
func (d *Decoder) readLine() (string, error) {
	line, err := d.readUntil('\n')
	if err != nil {
		return "", err
	}
	// The line feed is part of the frame too.
	if d.left <= 0 {
		return "", fmt.Errorf("%w: limit is %d bytes", ErrFrameTooLarge, d.max)
	}
	d.left--

	return strings.TrimSuffix(string(line), "\r"), nil
}
