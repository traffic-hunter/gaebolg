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

// Command names the kind of STOMP frame.
type Command string

const (
	Stomp       Command = "STOMP"
	Connect     Command = "CONNECT"
	Connected   Command = "CONNECTED"
	Send        Command = "SEND"
	Subscribe   Command = "SUBSCRIBE"
	Unsubscribe Command = "UNSUBSCRIBE"
	Ack         Command = "ACK"
	Nack        Command = "NACK"
	Begin       Command = "BEGIN"
	Abort       Command = "ABORT"
	Commit      Command = "COMMIT"
	Disconnect  Command = "DISCONNECT"
	Message     Command = "MESSAGE"
	Receipt     Command = "RECEIPT"
	Error       Command = "ERROR"

	// Heartbeat marks a heartbeat, which is a single line feed on the wire and not a real command.
	Heartbeat Command = "HEARTBEAT"
)

// valid reports whether c is a command that a frame can carry on the wire.
func (c Command) valid() bool {
	switch c {
	case Stomp, Connect, Connected, Send, Subscribe, Unsubscribe, Ack, Nack,
		Begin, Abort, Commit, Disconnect, Message, Receipt, Error:
		return true
	}
	return false
}

// HeaderName names a header of a STOMP frame.
type HeaderName string

// The header names the server uses. The decoder keeps these and drops every other one.
const (
	HeaderAcceptVersion HeaderName = "accept-version"
	HeaderHost          HeaderName = "host"
	HeaderLogin         HeaderName = "login"
	HeaderPasscode      HeaderName = "passcode"
	HeaderHeartBeat     HeaderName = "heart-beat"
	HeaderVersion       HeaderName = "version"
	HeaderSession       HeaderName = "session"
	HeaderServer        HeaderName = "server"
	HeaderDestination   HeaderName = "destination"
	HeaderID            HeaderName = "id"
	HeaderAck           HeaderName = "ack"
	HeaderTransaction   HeaderName = "transaction"
	HeaderReceipt       HeaderName = "receipt"
	HeaderMessageID     HeaderName = "message-id"
	HeaderSubscription  HeaderName = "subscription"
	HeaderReceiptID     HeaderName = "receipt-id"
	HeaderMessage       HeaderName = "message"
	HeaderContentLength HeaderName = "content-length"
	HeaderContentType   HeaderName = "content-type"
	HeaderGroup         HeaderName = "group"
	HeaderQueued        HeaderName = "queued"
	HeaderRefused       HeaderName = "refused"
)

// known reports whether n is one of the header names the decoder keeps.
func (n HeaderName) known() bool {
	switch n {
	case HeaderAcceptVersion, HeaderHost, HeaderLogin, HeaderPasscode, HeaderHeartBeat,
		HeaderVersion, HeaderSession, HeaderServer, HeaderDestination, HeaderID, HeaderAck,
		HeaderTransaction, HeaderReceipt, HeaderMessageID, HeaderSubscription,
		HeaderReceiptID, HeaderMessage, HeaderContentLength, HeaderContentType, HeaderGroup,
		HeaderQueued, HeaderRefused:
		return true
	}
	return false
}

// Header is one header line of a frame.
type Header struct {
	Name  HeaderName
	Value string
}

// Frame is one STOMP frame.
type Frame struct {
	Command Command
	Headers []Header
	Body    []byte
}

// Header returns the value of the first header called name. The second result tells a header
// with an empty value from one that is not there.
func (f Frame) Header(name HeaderName) (string, bool) {
	for _, h := range f.Headers {
		if h.Name == name {
			return h.Value, true
		}
	}

	return "", false
}

// AppendTo appends the wire form of f to dst and returns the extended slice.
func (f Frame) AppendTo(dst []byte) []byte {
	if f.Command == Heartbeat {
		return append(dst, '\n')
	}

	dst = append(dst, f.Command...)
	dst = append(dst, "\r\n"...)

	escape := f.Command != Connect && f.Command != Connected
	for _, h := range f.Headers {
		dst = append(dst, h.Name...)
		dst = append(dst, ':')

		if escape {
			dst = append(dst, escapeHeader(h.Value)...)
		} else {
			dst = append(dst, h.Value...)
		}

		dst = append(dst, "\r\n"...)
	}

	dst = append(dst, "\r\n"...)
	dst = append(dst, f.Body...)
	return append(dst, 0)
}
