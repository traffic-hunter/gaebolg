# Roadmap

Gaebolg's near-term direction is a single Go binary that serves STOMP clients
over TCP, TLS, and WebSocket. This roadmap describes areas of work rather than
release promises, and priorities may change as the work goes on.

## Where the work stands

- Done: the transport layer (TCP and TLS connections, a send queue with
  watermarks for each connection, graceful shutdown), the STOMP frame codec,
  STOMP sessions, and in-memory dispatch (a queue for each destination with
  subscribers, fanout delivery, an optional byte limit for each queue). The
  root `gaebolg` package puts them together, so the server delivers messages
  over TCP and TLS.
- Not done: everything below.

## Toward a complete server

- STOMP over WebSocket.
- A settings file for the server.

## Client compatibility

- Java and Spring Boot STOMP clients connect to Gaebolg unchanged.
- Error codes, destination groups, receipts, and MESSAGE headers stay the same
  once clients rely on them.

## Operations

- Measure the memory an idle connection costs at 100,000 connections on Linux.
- Local runtime monitoring.

## After the server

- A native Go client.

## Toward a first release

Before a first release, Gaebolg should serve STOMP over TCP, TLS, and
WebSocket, pass tests that run Java and Spring Boot STOMP clients against it,
and have a documented configuration and a repeatable release process.

Durable storage, clustering, and replicated delivery are not commitments in
this roadmap. Proposals for these areas should begin with a design discussion
and a clear account of their effect on Gaebolg's lightweight runtime model.

Suggestions are welcome through
[GitHub Issues](https://github.com/traffic-hunter/gaebolg/issues).
