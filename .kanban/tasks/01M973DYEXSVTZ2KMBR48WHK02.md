---
position_column: todo
position_ordinal: '8180'
title: 'Linux: HTTPClientTransport reads the full body before it processes an event stream'
---
## Facts (from the code, not tested on Linux)

- On Linux, `HTTPClientTransport.send` uses `session.data(for:)`. It reads the full body of the answer before it processes it.
- A server that asks a question in a call keeps the answer stream of that call open until the client answers. The client on Linux does not see the question, so the call does not end. Since 4db6a0f the question comes only on that stream.
- For an event stream, `processResponse(response:data:)` on Linux logs "SSE responses aren't fully supported on Linux" and gives the raw body to the client as one message. It does not parse the events. So a normal answer of `StatefulHTTPServerTransport`, which always answers with an event stream, is also not read correctly.
- On Linux, the client opens no standalone GET stream. With `streaming: true` it logs a warning and makes no GET. So the messages with no call also do not arrive.

## What

Read the answer stream of a POST event by event on Linux, and give each message to the client when it arrives. A possible way is a `URLSessionDataDelegate`, which gives the data in parts. Examine first what FoundationNetworking supports.

## Tests

- `HTTPCallStreamTests.swift` runs on Linux too (it has `#if !os(Linux)` now).

The coordinator said "not now" on 2026-12-06.