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
on TLS, a [login](docs/login.md), and the [monitor](docs/monitoring.md), which
are off otherwise. [`gaebolg.example.yml`](gaebolg.example.yml), which is in the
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

## Documentation

- [Destinations](docs/destinations.md): names, groups, and the `*` and `**`
  patterns
- [Full and Paused Queues](docs/full-and-paused-queues.md): when a message is
  dropped, and what its sender sees
- [Login](docs/login.md): let in only clients with the right login and passcode
- [Monitoring](docs/monitoring.md): watch and change a running server over HTTP
  or with `gaebolg-cli`
- [`gaebolg.example.yml`](gaebolg.example.yml): every setting and its default

About the project:

- [Contributing](CONTRIBUTING.md), with how to build and test Gaebolg
- [Roadmap](ROADMAP.md)
- [Releasing](RELEASING.md)
- [Maintainers](MAINTAINERS.md)
- [Security Policy](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)

## Support

- Report bugs and request features through
  [GitHub Issues](https://github.com/traffic-hunter/gaebolg/issues).
- Use an issue to discuss a proposed contribution before starting a large
  change.

## Contributors

Thanks to everyone who has contributed to Gaebolg.

<a href="https://github.com/traffic-hunter/gaebolg/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=traffic-hunter/gaebolg&max=100" alt="Gaebolg contributors"/>
</a>

See the full [GitHub contributors list](https://github.com/traffic-hunter/gaebolg/graphs/contributors).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
