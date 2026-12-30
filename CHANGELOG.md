# Changelog

## 1.2.0 — 2026-12-30

### Added

- **`socket.pause()` / `socket.resume()`** (client): gives up the connection and keeps the session while nobody
  looks at the application, so that heartbeats do not drain the battery of a phone. Work in progress is
  finished first; messages sent during the pause go over HTTP.

## 1.1.0 — 2026-12-30

### Added

- **Uploads** (PROTOCOL.md §3.4): `socket.upload(name, file)` and `io.handleUpload(name, { dir }, handler)`. Files of any
  size, sent in parts over HTTP next to the messages and written straight to the disk. They go on after a lost
  connection or session, a restart of the server, and, with `id`, after a reload of the page.

## 1.0.1 — 2026-12-29

### Added and changed

- **Temporary refusals.** A middleware may set `err.retryAfter` (ms, `ERROR.retryAfter`, PROTOCOL.md §4.3):
  the client keeps its session ids and buffered messages and tries again after that time plus the usual
  backoff. Any refusal used to stop it for good. Messages refused over HTTP do not count as transmitted. An
  overflow of the outbound buffer while a middleware is running is a temporary refusal too.
- **`middlewareTimeout`** (server, 15 s). A middleware that never called `next()` locked its client out for
  good and kept its socket in the rooms it had joined. It is now a temporary refusal.
- **`pollTimeout`** (client, 5 s). A WebSocket handshake that hangs without an error delayed long polling by
  up to three connection timeouts (a minute).
- An event sent to a name that only has a `handle()` handler was silently ignored. It now runs the
  handler, without a reply (both sides); a `RemoteError` thrown by it is ignored.
- HTTP transport: the answers of a batch waited for its slowest request. They are now sent as they become
  ready, and the client polls for the rest (PROTOCOL.md §3.3). Update the client together with the server:
  a 1.0.0 client does not poll for them, and gets them with its next request or the WebSocket.

### Fixed

- **Security:** a middleware that threw or rejected without a reason (`Promise.reject()`) let the client in. It
  refuses the client now.
- **Security:** out-of-order messages sent over HTTP were limited in number (1000) but not in size: one
  client could make the server hold 1000 × `maxPayload`. They are now limited to three request bodies of
  the maximum size, and a request with dropped messages is answered at once (PROTOCOL.md §3.3).
- A socket that joined rooms in a middleware stayed in them when it was refused or its client left
  meanwhile: it was never released, and broadcasts filled its buffer.
- `probe()`, also called on page events, tried again at once although the server had asked to wait
  (`retryAfter`).
- Several replies near `maxPayload` could end the session with `buffer overflow`. `maxBufferedBytes` is now
  max(16 MiB, 4 × `maxPayload`) by default.
- A late final refusal over one transport closed the session that the other one had opened meanwhile.
- HTTP transport: messages that did not fit in one response (`WELCOME.more`) were downloaded several times
  by parallel requests. One poll at a time fetches them now.
- HTTP transport: during long polling, answers were downloaded twice: in the response of their batch and by
  the poll. The client acknowledges them within 300 ms, also when it has nothing else to send.
- With `reconnection: false` or `reconnectionAttempts` used up, a client whose long polling did not work
  either kept trying forever. It now becomes inactive. After the loss of a connection, also of long polling,
  all attempts are available again.
- A client that gave up could do so without any event, and `active` was still true in the handler of its last
  `connect_error` or `disconnect`. The end is always reported now, with `active === false`.

## 1.0.0 — 2026-12-29

First public release.

- Wire protocol `dxsocket.1` ([PROTOCOL.md](PROTOCOL.md)): JSON messages with binary
  attachments, sessions with per-direction sequence numbers and cumulative acknowledgements,
  resume with retransmission, explicit session loss with a reason, heartbeat and liveness probes.
- Server (`dxsocket`): own RFC 6455 WebSocket server and HTTP batch transport on `node:http`,
  zero dependencies. socket.io-style API: namespaces, middlewares, rooms (`to`/`in`/`except`
  union semantics), broadcasts serialized once, `volatile`, acks and `emitWithAck`. Sessions
  survive transport loss (`suspend`/`resume`; `disconnect` only when the session ends). RPC:
  `io.handle()` / `socket.handle()`, `request()`, `RemoteError`, fail-fast `NO_HANDLER`.
- Client (`dxsocket/client`, browsers and Node ≥ 22): reliable buffered emits and requests
  across reconnects, `recovered` and `lostReason`, HTTP transport before the WebSocket is open,
  long-poll fallback, page lifecycle handling (visibility, bfcache, `online`; on unload a closing
  beacon plus a WebSocket CLOSE), `probe()`. Tested in Chromium, Firefox and WebKit.
  Prebuilt bundles: `dist/dxsocket.mjs` (ES module) and `dist/dxsocket.js` (classic script,
  `window.dxsocket`).
- TypeScript declarations (`types/`).

### Fixed before release

- **Security:** WebSocket data that arrived in the same packet as the upgrade request was processed
  too early; an invalid message there crashed the server process.
- **Security:** a WebSocket message sent in very many tiny TCP segments took quadratic time to
  assemble: 128 KB sent byte by byte blocked the server for seconds.
- HTTP transport: `auth` was only sent while creating a session, so when a resume failed (session
  expired, server restarted) the middlewares refused the new session and the client stopped
  reconnecting. It is now sent with every request (PROTOCOL.md §4.1).
- HTTP transport: a request whose resume failed was held for up to `wait` ms before the client
  learned about the loss. It is now answered at once (PROTOCOL.md §3.3).
- Long polling stopped after a session loss while `connected` stayed `true`. It now goes on in the
  new session, and the loss is reported: `disconnect` (`session lost`), then `connect` with
  `recovered === false` and `lostReason`.
- Client: the answer of a slow request handler could be sent after a session loss and answer a
  different request of the new session. Such answers are dropped (PROTOCOL.md §4.5).
- Server: if creating a session failed while several requests with the same `sid` waited for it,
  each of them created a session, and all but one were never released.
- **Security:** `socket.id` was the session id, which the client may choose, and every socket is in
  the room named by its id: a client could join any room whose name looks like an id (UUIDs,
  database ids). The server now always generates `socket.id` itself and sends it as `WELCOME.id`;
  `sid` is only used to resume the session (PROTOCOL.md §4.2, §5.3).
- A message that took longer than `pingInterval + pingTimeout` to transfer (or `probeTimeout` when a
  page became visible) was cut off and resent from the start, possibly forever. Now any progress
  counts as activity: the receiver of a large message sends `ACK` while it arrives, the server
  splits messages over 16 KiB into fragments for clients that support it (`HELLO.fragments`), and
  HTTP requests time out by lack of progress (PROTOCOL.md §3.2, §3.3, §7).
- HTTP transport: a message close to `maxPayload` could not fit in a request next to `HELLO` and
  blocked the stream of a long-polling client. Request bodies may now exceed `maxPayload` by
  64 KiB (PROTOCOL.md §3.3 "Body size").
- Long polling: the first poll of a client that is not connected yet is answered at once, so
  `connect` no longer waits up to `pingInterval` when the server has nothing to send.
- `onAny()` listeners no longer count as request handlers: a request without a handler or `on()`
  listener fails with `NO_HANDLER` instead of hanging (both sides).
- Client: acknowledged messages are released at once; a buffered message keeps one copy of its
  payload (the application's arguments only when `onDrop` is set), and binary data is copied at
  `emit`, so changing the buffer afterwards does not affect what is sent, also after a session
  loss.
