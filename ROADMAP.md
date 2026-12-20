# Roadmap

Gaebolg's near-term direction is to finish the port of the Titan server, so
that a single Go binary serves the same STOMP clients Titan does. This roadmap
describes areas of work rather than release promises, and priorities may
change as the port goes on.

## Where the port stands

- Done: the transport layer (TCP and TLS connections, a send queue with
  watermarks for each connection, graceful shutdown) and the STOMP frame
  codec.
- Not done: everything below. The server cannot run yet.

## Toward a server that runs

- STOMP sessions on top of the frame codec, and the root `gaebolg` package
  that puts transport, STOMP, and dispatch together.
- In-memory dispatch: destination queues and fanout delivery to subscribers.
- STOMP over WebSocket.
- A settings file for the server.

## Compatibility with Titan

- Titan's Java client and Spring Boot client connect to Gaebolg unchanged.
- Error codes, destination groups, receipts, and MESSAGE headers behave as
  they do on the Titan server.

## Operations

- Measure the memory an idle connection costs at 100,000 connections on Linux,
  and compare it with Titan under the same conditions.
- Local runtime monitoring, as Titan has.

## After the server

- A native Go client.

## Toward a first release

Before a first release, Gaebolg should serve STOMP over TCP, TLS, and
WebSocket, pass tests that run Titan's clients against it, and have a
documented configuration and a repeatable release process.

Durable storage, clustering, and replicated delivery are not commitments in
this roadmap. Proposals for these areas should begin with a design discussion
and a clear account of their effect on Gaebolg's lightweight runtime model.

Suggestions are welcome through
[GitHub Issues](https://github.com/traffic-hunter/gaebolg/issues).
