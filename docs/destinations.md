# Destinations

A destination is one to eight segments, each a `/` followed by letters,
digits, `_`, `-`, or `.`, such as `/orders/created` or `/topic/price.stock`,
and at most 256 bytes in all. Only `/` separates segments: a dot is a character
like any other. The limits keep the cost of routing one message small. The
`group` header of SUBSCRIBE and SEND puts it in a group named with up to 64
letters, digits, `_`, or `-`; without the header it is in the group `default`.
A message never leaves its group.

A segment of `*` or `**` makes the destination a pattern. `*` matches exactly
one segment, and `**` matches zero or more. Either may stand anywhere and more
than once, but always as a whole segment: `/orders/ord*` is not a destination.
A wildcard counts toward the eight segments, though `**` matches destinations
of any depth up to the limit.

| Pattern        | Matches                                     | Does not match           |
| -------------- | ------------------------------------------- | ------------------------ |
| `/orders/*`    | `/orders/a`, `/orders/b`                    | `/orders`, `/orders/a/x` |
| `/orders/**`   | `/orders`, `/orders/a`, `/orders/a/x`       | `/payments`              |
| `/*`           | `/orders`, `/payments`                      | `/orders/a`              |
| `/**`          | every destination of the group              |                          |
| `/queue/**/ee` | `/queue/ee`, `/queue/a/ee`, `/queue/a/b/ee` | `/queue/a/ee/x`          |

A SUBSCRIBE to a pattern gets the messages of every destination it matches,
including destinations first used after it subscribed. Each MESSAGE frame names
the destination the message was sent to, not the pattern.

A SEND to a pattern reaches every matching destination that has a queue at
that moment: one with a subscriber of its own, or one a pattern subscription
matched when a message was last sent to it. A queue of the second kind is
dropped once it has been empty for 60 seconds, so destinations that are used
once do not fill the memory, and the next message to the destination makes a
new one. `dispatch.idle-queue-timeout` in the settings file changes the time
or turns this off. Each subscriber gets the message with
its own destination and the same `message-id`. The receipt also tells how many
queues took the message and how many refused it, such as a paused one:

```text
RECEIPT
receipt-id:s-1
message-id:G-K7Q2M4X9PAB3C-20261220061530123-7
queued:2
refused:1
```

A pattern that matches no queue drops the message, and the receipt says
`queued:0`. When every queue refused it, the SEND is answered like one to a
single destination that refuses it; see
[Full and Paused Queues](full-and-paused-queues.md). Pausing, limiting,
resetting, or purging a queue names one destination, never a pattern.
