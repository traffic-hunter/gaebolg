<p align="center">
  <img src=".github/assets/gaebolg-lockup.svg" alt="Gaebolg" width="420">
</p>

# Gaebolg

Gaebolg is a lightweight message dispatch server for real-time STOMP messaging
over TCP and WebSocket, written in Go: an in-memory destination queue, fanout
delivery, and local runtime monitoring, shipped as a single binary. Gaebolg uses an at-most-once delivery attempt model: each
accepted message gets one live delivery attempt per matching subscription,
without durable retry or replay.

Use Gaebolg for notifications, chat-style messaging, telemetry fanout, and live
interaction backends where messages can be handled in memory. Gaebolg is not an
in-process event bus or a durable broker replacement.

> **Early versions:** while the major version is 0, a minor version may change
> the settings or the Go API, and its release notes say so. What clients see on
> the wire does not change; see [Project Scope](#project-scope).

## Why Gaebolg?

Some messages matter only now: a notification, a price, a chat line, a sensor
reading. A durable broker stores and replicates them so they can be read again
later, which costs storage and operation that these messages do not need.
Gaebolg hands each message to whoever is subscribed at that moment and keeps no
copy.

- **Little to run.** One binary with no database, cluster, or other service
  beside it. It starts with no settings at all.
- **A standard protocol.** Clients speak STOMP 1.2 over TCP or WebSocket, so
  they use a STOMP library they already have instead of one made for Gaebolg.
- **Destinations need no setup.** Subscribe to `/orders/created`, or to every
  order with `/orders/**`. Nothing has to be created first.
- **A slow client does not hold up the others.** A client that cannot keep up
  misses messages, while the others still get theirs.
- **You can see and change it while it runs.** `gaebolg-cli` shows connections,
  queues, and message rates in a terminal, and pauses, limits, or purges a
  destination without a restart.

Do not choose Gaebolg when a message has to survive a restart, be replayed, or
reach a client that was offline when it was sent. A durable broker such as
Kafka or RabbitMQ is made for that.

## Getting Started

### Install

Pick one:

- **A binary.** [Releases](https://github.com/traffic-hunter/gaebolg/releases)
  have archives of `gaebolg`, the server, and `gaebolg-cli`, the command-line
  tool, for Linux, macOS, and Windows, with their checksums in `SHA256SUMS`.
  The macOS binaries are not signed, so macOS stops one that a browser
  downloaded; `go install` avoids that.
- **Docker**, for Linux on amd64 and arm64:

  ```bash
  docker run --rm -p 61613:61613 ghcr.io/traffic-hunter/gaebolg:latest
  ```

- **Go**, 1.26 or newer:

  ```bash
  go install github.com/traffic-hunter/gaebolg/cmd/gaebolg@latest
  go install github.com/traffic-hunter/gaebolg/cli/cmd/gaebolg-cli@latest
  ```

### Run

The server needs no settings. It listens for STOMP over TCP on port 61613:

```bash
gaebolg
```

Any STOMP 1.2 client can connect. Without one at hand, `nc` will do. Subscribe
in one terminal:

```bash
(printf 'CONNECT\naccept-version:1.2\nhost:localhost\n\n\0'
 printf 'SUBSCRIBE\nid:0\ndestination:/orders/*\n\n\0'; cat) | nc localhost 61613
```

And send in another. The first one prints a MESSAGE frame with `hello`:

```bash
(printf 'CONNECT\naccept-version:1.2\nhost:localhost\n\n\0'
 printf 'SEND\ndestination:/orders/created\n\nhello\0'; sleep 1) | nc localhost 61613
```

### Settings

A settings file changes the defaults, switches from TCP to WebSocket, and turns
on TLS, a [login](#login), and the [monitor](#monitoring), which are off
otherwise. [`gaebolg.example.yml`](gaebolg.example.yml), which is in the
server's archives too, lists every setting. Copy it, change what you need, and
start the server with it:

```bash
gaebolg -config gaebolg.yml
```

The image reads the file from wherever it is mounted:

```bash
docker run --rm -p 61613:61613 -v "$PWD/gaebolg.yml:/gaebolg.yml:ro" \
  ghcr.io/traffic-hunter/gaebolg:latest -config /gaebolg.yml
```

`gaebolg -help` lists the flags, and `gaebolg -version` prints the version.

## Delivery Guarantees

Gaebolg supports only at-most-once delivery today. At-least-once and
exactly-once delivery are planned; see the [roadmap](ROADMAP.md).

| Guarantee     | A subscriber gets each message                     | Status    |
| ------------- | -------------------------------------------------- | --------- |
| At most once  | once, or not at all if it disconnects or is slow   | Supported |
| At least once | once or more, since one without an ACK comes again | Planned   |
| Exactly once  | once                                               | Planned   |

## Project Scope

- STOMP over TCP and WebSocket is the primary protocol surface.
- Dispatch and fanout state is held in memory.
- Error codes, destination groups, receipts, and MESSAGE headers are a wire
  contract: once clients rely on them, they do not change.
- Durable storage, clustering, and replicated delivery are not runtime
  guarantees.
- Delivery uses an at-most-once attempt model. A SEND receipt confirms queue
  admission, not subscriber processing.
- A message to a subscription with `ack:client` or `ack:client-individual`
  carries an `ack` header, whose value an ACK or NACK sends back as its `id`.
  The server answers both but redelivers nothing.
- Every SEND gets a `message-id` such as `G-K7Q2M4X9PAB3C-20261220061530123-42`:
  the `session` header of the sender's CONNECTED frame, the time in UTC as
  `yyyyMMddHHmmssSSS`, and the number of the SEND in its session. The MESSAGE
  frames, the SEND receipt, and an ERROR frame that refuses the SEND carry it,
  and the server logs each session under the same session id, so a message can
  be traced from the client to the server's log.
- A frame has at most 100 headers. The MESSAGE frames for a SEND carry the
  headers its sender made up, such as `x-trace`, next to the ones the server
  sets. Headers with a meaning of their own in SEND or MESSAGE, such as
  `receipt`, `ack`, and `message-id`, are not passed on, and neither are `login`
  and `passcode`.

## Destinations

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
single destination that refuses it, as the next section describes. Pausing,
limiting, resetting, or purging a queue names one destination, never a pattern.

## Full and Paused Queues

A queue has no byte limit unless `dispatch.max-pending-bytes` or the policy of
its destination sets one, and a destination can be paused while the server
runs. Neither is the sender's fault, so neither closes its connection:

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

## Login

Every client may connect unless the server has a login and a passcode. With
them, a client must send both in the `login` and `passcode` headers of its
CONNECT frame, over TCP and WebSocket alike. Any other client gets the ERROR
code `2004`, and its connection is closed.

The server reads them from its environment, so a secret store or an
orchestrator can hand them over:

```bash
GAEBOLG_AUTH_LOGIN=app GAEBOLG_AUTH_PASSCODE=<passcode> gaebolg
```

They can also stand in the settings file. A variable wins over its key, so the
login can stay in the file while the passcode comes from the environment:

| Variable                | Key in the settings file |
| ----------------------- | ------------------------ |
| `GAEBOLG_AUTH_LOGIN`    | `auth.login`             |
| `GAEBOLG_AUTH_PASSCODE` | `auth.passcode`          |
| `GAEBOLG_MONITOR_TOKEN` | `monitor.token`          |

The server does not start with only one of the login and the passcode, or with
a variable that is set but empty, so a secret that did not arrive never leaves
it open. It reads all three once, at start. The monitor token is read only when
the settings file has a `monitor:` block.

There is one login for the whole server, and it gives access to every
destination. A Go program that embeds the server can check logins in its own
way with `Config.Authenticate`. STOMP sends the passcode as plain text, so use
TLS wherever the network is not trusted.

## Monitoring

With a `monitor:` block in the settings, the server also serves its state as
JSON over HTTP, on `127.0.0.1:7777` unless the block names another address. In
a container it has to, such as `:7777`, to be reached from outside:

```bash
curl -H "Authorization: Bearer <token>" http://127.0.0.1:7777/monitor/snapshot
```

With a token, the monitor also changes some settings of the running server:
the log level, which changes at once, and the limits for the connections and
queues made after the change. The server holds the change in memory only, so a
restart goes back to the settings file. Without a token, the monitor only
reads.

```bash
curl -X PATCH -H "Authorization: Bearer <token>" \
  -d '{"log":{"level":"debug"},"stomp":{"maxSubscriptions":500}}' \
  http://127.0.0.1:7777/monitor/settings
```

The token also changes the queue of one destination, named by `destination`
and, outside the default group, `group`. A PATCH pauses or resumes it or gives
it byte limits of its own, a DELETE puts it back on the settings, and a POST to
`/monitor/queues/purge` drops the messages it still holds. A paused
destination drops every message sent to it, while its queue still delivers what
it holds. These changes are held in memory too.

```bash
curl -X PATCH -H "Authorization: Bearer <token>" \
  -d '{"paused":true,"maxPendingBytes":65536}' \
  'http://127.0.0.1:7777/monitor/queues?destination=/orders&group=team-a'
curl -X POST -H "Authorization: Bearer <token>" \
  'http://127.0.0.1:7777/monitor/queues/purge?destination=/orders&group=team-a'
```

`gaebolg-cli` shows the same state in a terminal:

```bash
export GAEBOLG_MONITOR_TOKEN=<token>
gaebolg-cli                       # menu: dashboard, queues, settings
gaebolg-cli monitor --view queues # dashboard, refreshed every second
gaebolg-cli queue list --group default
gaebolg-cli queue pause /orders --group team-a
gaebolg-cli queue limit /orders --max-pending-bytes 65536
gaebolg-cli queue purge /orders --yes
gaebolg-cli settings set --log-level debug --max-subscriptions 500
```

The dashboard has three views: `overview` (connections, sessions, message
counts with their rate per second, ERROR frames sent, queues), `queues`, and
`runtime` (goroutines, heap, GC). `--addr` points the tool at a monitor other
than `127.0.0.1:7777`, `--once` prints one snapshot and exits, and
`gaebolg-cli --help` lists every flag. `settings` shows the settings that can
change, and `settings set` changes those whose flags are given. `queue pause`,
`resume`, `limit`, `reset`, and `purge` change one queue; `purge` asks before
it drops anything, or needs `--yes` outside a terminal. The token can
also be given with `--token`, though the environment keeps it out of the
process list.

## Support

- Report bugs and request features through
  [GitHub Issues](https://github.com/traffic-hunter/gaebolg/issues).
- Use an issue to discuss a proposed contribution before starting a large
  change.

## Development

Requirements:

- Go 1.26+

```bash
go build ./...
go test ./...
(cd cli && go test ./...)
```

`gaebolg-cli` is a Go module of its own under [`cli/`](cli), so the server does
not carry its dependencies.

Run the server with the example settings, which hold the defaults:

```bash
go run ./cmd/gaebolg -config gaebolg.example.yml
```

Project policies and direction:

- [Contributing](CONTRIBUTING.md)
- [Roadmap](ROADMAP.md)
- [Maintainers](MAINTAINERS.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)

## Contributors

Thanks to everyone who has contributed to Gaebolg.

<a href="https://github.com/traffic-hunter/gaebolg/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=traffic-hunter/gaebolg&max=100" alt="Gaebolg contributors"/>
</a>

See the full [GitHub contributors list](https://github.com/traffic-hunter/gaebolg/graphs/contributors).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
