# Full and Paused Queues

A queue has no byte limit unless `dispatch.max-pending-bytes` or the policy of
its destination sets one, and a destination can be paused while the server runs;
see [Monitoring](monitoring.md). Neither is the sender's fault, so neither
closes its connection:

| The SEND goes to                     | What happens                                                  | Connection |
| ------------------------------------ | ------------------------------------------------------------- | ---------- |
| a full queue                         | it waits up to a second for room, then the message is dropped | stays open |
| a paused destination                 | the message is dropped at once                                | stays open |
| a queue with a limit below its size  | ERROR code `1002`                                             | is closed  |

A dropped message gets no RECEIPT, because clients read one as success. A
sender that has to know asks for a receipt and treats one that does not come as
a failure. While a SEND waits, the server reads nothing more from that
connection, which slows the sender down to what the queue can take. Other
connections go on.

The monitor counts the dropped messages as refused. The server logs a warning
with their number, at most every 10 seconds for each connection, and at debug
level the `message-id` of each.
