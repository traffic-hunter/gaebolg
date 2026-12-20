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
	"testing"

	"github.com/traffic-hunter/gaebolg/internal/dispatch"
)

// request sends a frame of command with the given header lines and a receipt header, and
// waits for the receipt.
func (c *client) request(command string, headers ...string) {
	c.t.Helper()

	c.write(command + "\n" + lines(headers) + "receipt:r\n\n\x00")
	c.expectReceipt("r")
}

func TestAckAndNackGetReceipts(t *testing.T) {
	addr := startServer(t, Options{})
	c := dial(t, addr)
	c.connect()

	c.request("ACK", "id:m-1")
	c.request("NACK", "id:m-2")
}

func TestAckWithoutIDIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for command, detail := range map[string]string{
		"ACK":  "Wrong ack id, Id is required.",
		"NACK": "Wrong nack id, Id is required.",
	} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\n\n\x00")
			c.expectError("3300 Invalid ACK", detail)
		})
	}
}

func TestAckInTransaction(t *testing.T) {
	addr := startServer(t, Options{})
	c := dial(t, addr)
	c.connect()

	c.request("BEGIN", "transaction:tx-1")
	c.request("ACK", "id:m-1", "transaction:tx-1")
	c.request("NACK", "id:m-2", "transaction:tx-1")
	c.request("COMMIT", "transaction:tx-1")
}

func TestAckInUnknownTransactionIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"ACK", "NACK"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\nid:m-1\ntransaction:tx-1\n\n\x00")
			c.expectError("3302 Unknown transaction", "Unknown transaction id = tx-1")
		})
	}
}

func TestTransactionEndsWithCommitOrAbort(t *testing.T) {
	addr := startServer(t, Options{})
	c := dial(t, addr)
	c.connect()

	c.request("BEGIN", "transaction:tx-1")
	c.request("COMMIT", "transaction:tx-1")

	// The id is free again once the transaction ends.
	c.request("BEGIN", "transaction:tx-1")
	c.request("ABORT", "transaction:tx-1")

	c.write("COMMIT\ntransaction:tx-1\n\n\x00")
	c.expectError("3302 Unknown transaction", "Unknown transaction id = tx-1")
}

func TestTransactionWithoutIDIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"BEGIN", "COMMIT", "ABORT"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\n\n\x00")
			c.expectError("3301 Invalid transaction", "Transaction id is required.")
		})
	}
}

func TestUnknownTransactionIsRejected(t *testing.T) {
	addr := startServer(t, Options{})

	for _, command := range []string{"COMMIT", "ABORT"} {
		t.Run(command, func(t *testing.T) {
			c := dial(t, addr)
			c.connect()
			c.write(command + "\ntransaction:tx-1\n\n\x00")
			c.expectError("3302 Unknown transaction", "Unknown transaction id = tx-1")
		})
	}
}

func TestDuplicateTransactionIsRejected(t *testing.T) {
	addr := startServer(t, Options{})
	c := dial(t, addr)
	c.connect()
	c.request("BEGIN", "transaction:tx-1")

	c.write("BEGIN\ntransaction:tx-1\n\n\x00")
	c.expectError("3303 Duplicate transaction", "Transaction id = tx-1")
}

func TestTransactionsBelongToTheirSession(t *testing.T) {
	addr := startServer(t, Options{})
	a := dial(t, addr)
	a.connect()
	b := dial(t, addr)
	b.connect()

	a.request("BEGIN", "transaction:tx-1")
	b.request("BEGIN", "transaction:tx-1")
	a.request("ABORT", "transaction:tx-1")
	b.request("COMMIT", "transaction:tx-1")
}

// A SEND in a transaction is delivered as it arrives: COMMIT does not send it again, and
// ABORT does not take it back.
func TestSendInTransactionIsDeliveredAtOnce(t *testing.T) {
	addr, _ := startGateway(t, Options{}, dispatch.Options{})
	sub := dial(t, addr)
	sub.connect()
	sub.subscribe("id:a", "destination:/orders")

	pub := dial(t, addr)
	pub.connect()
	pub.request("BEGIN", "transaction:tx-1")
	pub.request("SEND", "destination:/orders", "transaction:tx-1")
	if f := sub.readMessage(); len(f.Body) != 0 {
		t.Fatalf("body is %q, want none", f.Body)
	}

	pub.request("COMMIT", "transaction:tx-1")
	pub.write("SEND\ndestination:/orders\n\nafter\x00")
	if f := sub.readMessage(); string(f.Body) != "after" {
		t.Fatalf("got %q, want the message sent after COMMIT", f.Body)
	}
}
