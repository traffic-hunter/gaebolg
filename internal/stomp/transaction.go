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

import "strings"

// A transaction is only an id the session remembers between BEGIN and COMMIT or ABORT.
// Nothing waits in it: a SEND is delivered as it arrives, transaction or not, and an ACK or
// NACK has nothing to undo, since every delivery is a single attempt.

// ack answers an ACK or NACK frame. It checks that the frame names a message and, when it
// names a transaction, that the transaction is open.
func (s *session) ack(f Frame) {
	if _, ok := f.Header(HeaderID); !ok {
		s.reject(f, codeInvalidAck,
			"Wrong "+strings.ToLower(string(f.Command))+" id, Id is required.")
		return
	}
	if tx, ok := f.Header(HeaderTransaction); ok {
		if _, open := s.txs[tx]; !open {
			s.reject(f, codeUnknownTransaction, "Unknown transaction id = "+tx)
			return
		}
	}
	s.receipt(f)
}

// begin answers a BEGIN frame by opening the transaction it names.
func (s *session) begin(f Frame) {
	tx, ok := f.Header(HeaderTransaction)
	if !ok {
		s.reject(f, codeInvalidTransaction, "Transaction id is required.")
		return
	}
	if _, open := s.txs[tx]; open {
		s.reject(f, codeDuplicateTransaction, "Transaction id = "+tx)
		return
	}

	if s.txs == nil {
		s.txs = make(map[string]struct{})
	}
	s.txs[tx] = struct{}{}
	s.receipt(f)
}

// endTransaction answers a COMMIT or ABORT frame by closing the transaction it names. The
// two do the same, since nothing waits in a transaction.
func (s *session) endTransaction(f Frame) {
	tx, ok := f.Header(HeaderTransaction)
	if !ok {
		s.reject(f, codeInvalidTransaction, "Transaction id is required.")
		return
	}
	if _, open := s.txs[tx]; !open {
		s.reject(f, codeUnknownTransaction, "Unknown transaction id = "+tx)
		return
	}

	delete(s.txs, tx)
	s.receipt(f)
}
