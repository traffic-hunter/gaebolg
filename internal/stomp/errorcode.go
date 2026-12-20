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

import "strconv"

// errorCode is a numbered reason for an ERROR frame. The numbers and texts are those of
// Titan's StompErrorCode, so a client written for Titan reads them here as it does there.
type errorCode struct {
	number int
	text   string
}

var (
	codeNotConnected         = errorCode{2000, "Not connected"}
	codeAlreadyConnected     = errorCode{2001, "Already connected"}
	codeUnsupportedVersion   = errorCode{2002, "Unsupported version"}
	codeConnectTimeout       = errorCode{2003, "CONNECT timeout"}
	codeAuthenticationFailed = errorCode{2004, "Authentication failed"}
	codeFrameTooLarge        = errorCode{2100, "Frame too large"}
	codeInvalidFrame         = errorCode{2101, "Invalid frame"}
)

// frame returns the ERROR frame for e. Its message header holds the number and the text,
// and detail is its body.
func (e errorCode) frame(detail string) Frame {
	return Frame{
		Command: Error,
		Headers: []Header{
			{HeaderMessage, strconv.Itoa(e.number) + " " + e.text},
			{HeaderContentType, "text/plain"},
			{HeaderContentLength, strconv.Itoa(len(detail))},
		},
		Body: []byte(detail),
	}
}
