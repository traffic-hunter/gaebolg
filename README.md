<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/gaebolg-lockup-dark.svg">
    <img src=".github/assets/gaebolg-lockup.svg" alt="Gaebolg" width="420">
  </picture>
</p>

# Gaebolg

Gaebolg is a lightweight message dispatch server for real-time STOMP messaging
over TCP and WebSocket, written in Go. It is the Go port of the
[Titan](https://github.com/traffic-hunter/titan) server: an in-memory
destination queue, fanout delivery, and local runtime monitoring, shipped as a
single binary. Gaebolg uses an at-most-once delivery attempt model: each
accepted message gets one live delivery attempt per matching subscription,
without durable retry or replay.

Use Gaebolg for notifications, chat-style messaging, telemetry fanout, and live
interaction backends where messages can be handled in memory. Gaebolg is not an
in-process event bus or a durable broker replacement.

> **Work in progress:** Gaebolg is being ported from Titan. It accepts STOMP
> connections but does not deliver messages yet.
> There are no releases. Until the first release, use the
> [Titan server](https://github.com/traffic-hunter/titan).

## Why Gaebolg?

- **One binary.** No JVM to install or tune. Build it, copy it, run it.
- **Many connections.** Each connection is served by goroutines on Go's
  network poller instead of a hand-written event loop, which keeps the
  per-connection cost low as the connection count grows.
- **Existing clients keep working.** Gaebolg speaks the same STOMP as Titan, so
  the Titan Java client and the Spring Boot client connect without changes.
- **Any STOMP client.** Gaebolg uses standard STOMP headers and semantics, so
  clients that are not Titan's work too.
- **Go client.** A native Go client is planned alongside the Java clients.

Choose Gaebolg when lightweight, in-memory STOMP dispatch is the goal. Choose a
durable broker such as Kafka or RabbitMQ when persistence, replicated logs,
clustering, or guaranteed recovery across server restarts is required.

## Project Scope

- STOMP over TCP and WebSocket is the primary protocol surface.
- Dispatch and fanout state is held in memory.
- Compatibility with Titan's Java and Spring Boot clients is a goal of the
  port: error codes, destination groups, receipts, and MESSAGE headers behave
  as they do on the Titan server.
- Durable storage, clustering, and replicated delivery are not runtime
  guarantees.
- Delivery uses an at-most-once attempt model. A SEND receipt confirms queue
  admission, not subscriber processing.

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
  <img src="https://contrib.rocks/image?repo=traffic-hunter/gaebolg" alt="Gaebolg contributors"/>
</a>

See the full [GitHub contributors list](https://github.com/traffic-hunter/gaebolg/graphs/contributors).

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE).
