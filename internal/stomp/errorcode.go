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

// errorCode is a numbered reason for an ERROR frame. Clients may read the number, so it
// never changes once given.
type errorCode struct {
	number int
	text   string
}

var (
	// The reasons a destination queue refuses a message.
	codeQueueFull       = errorCode{1000, "Queue full"}
	codeQueuePaused     = errorCode{1001, "Queue paused"}
	codeMessageTooLarge = errorCode{1002, "Message too large"}

	codeNotConnected         = errorCode{2000, "Not connected"}
	codeAlreadyConnected     = errorCode{2001, "Already connected"}
	codeUnsupportedVersion   = errorCode{2002, "Unsupported version"}
	codeConnectTimeout       = errorCode{2003, "CONNECT timeout"}
	codeAuthenticationFailed = errorCode{2004, "Authentication failed"}
	codeFrameTooLarge        = errorCode{2100, "Frame too large"}
	codeInvalidFrame         = errorCode{2101, "Invalid frame"}

	codeInvalidSubscribe      = errorCode{3000, "Invalid SUBSCRIBE"}
	codeTooManySubscriptions  = errorCode{3001, "Too many subscriptions"}
	codeDuplicateSubscription = errorCode{3002, "Duplicate subscription"}
	codeInvalidUnsubscribe    = errorCode{3100, "Invalid UNSUBSCRIBE"}
	codeUnknownSubscription   = errorCode{3101, "Unknown subscription"}
	codeInvalidSend           = errorCode{3200, "Invalid SEND"}
	codeDispatchFailed        = errorCode{3201, "Dispatch failed"}
	codeInvalidAck            = errorCode{3300, "Invalid ACK"}
	codeInvalidTransaction    = errorCode{3301, "Invalid transaction"}
	codeUnknownTransaction    = errorCode{3302, "Unknown transaction"}
	codeDuplicateTransaction  = errorCode{3303, "Duplicate transaction"}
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
