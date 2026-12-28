# dxsocket — plan

Stages are ordered by dependency. Each stage ends with passing tests; reliability-related stages
also with chaos tests.

dxsocket is a general-purpose library for anyone replacing socket.io. Talkvio
(`SOCKET_IO.usage.md`) is the first consumer and drives priorities, but nothing Talkvio-specific
goes into the library.

## Decisions so far

| Topic | Decision |
|---|---|
| Language | Plain JavaScript, ESM, JSDoc + hand-written `.d.ts`, zero runtime dependencies |
| Transports | WebSocket (main) + HTTP batches (fast start, requests during reconnect, long-poll fallback) |
| Audience | General-purpose open library (npm `dxsocket`); Talkvio is the first consumer, not the target |
| Namespaces | `io.of('/ns')` supported; one session = one namespace (a client socket per namespace has its own WebSocket); no multiplexing in v1 |
| Scale | Single process first; adapter interface kept in mind for a cluster later |
| Lost-session messages | Never-sent messages go to the new session; sent-but-unacked are dropped by default, opt-in resend |
| Server `disconnect` | Fires only when the session ends; `suspend`/`resume` events for transport changes |
| Rooms | socket.io semantics: chained `to()` = union, `except()` = exclusion, string keys |
| Talkvio | Reference only: Talkvio will be patched during migration, so dxsocket follows socket.io/Talkvio only where that is the better design |
| RPC | First-class: `FAIL` message (remote errors, fail-fast `NO_HANDLER`); server-level handlers `io.handle(name, async (socket, ...args) => result)` registered once, not per connection; client `socket.request(name, ...args)` → Promise (`emitWithAck` kept as alias). socket.io-style `on(name, (...args, cb))` still works |
| Auth | Once per session (`HELLO.auth` → `io.use`, re-checked on resume), user kept in `socket.data`; no credentials in every request |
| HTTP transport | Used for every message while the WebSocket is not open (start, reconnects), not only as a fallback; long polling only after repeated WebSocket failures |
| HTTP "transmitted" | A batch rejected before processing (400/403/405/413/503) or failing at the network level within 1 s does not count as transmitted, so offline emits survive a session loss |
| Large uploads | Not a library feature: app-level chunks over reliable messages (no retry logic needed — chunks survive reconnects) or a plain HTTP upload; keep `maxPayload` moderate to avoid head-of-line blocking |
| Closing beacon | On final `pagehide` the client sends `[HELLO, CLOSE]` by `sendBeacon` always (first), plus CLOSE over the WebSocket; a closing batch that cannot resume never creates a session |
| Browser global | The classic-script bundle defines `window.dxsocket` (`dxsocket.io()`), not `window.io`, so socket.io's client can be loaded on the same page during a migration |
| HTTP body size | `maxPayload + 64 KiB`: a message of up to `maxPayload` always fits next to `HELLO`; clients keep the messages of a batch within `maxPayload` |
| `onAny()` and requests | Observers only, not handlers: a request with no handler or `on()` listener fails with `NO_HANDLER` (fail-fast beats a catch-all that may never answer) |
| Outbound buffer limits | Server: 10000 messages / max(16 MiB, maxPayload) per session, also while connected (unacknowledged messages); exceeding them ends the session explicitly (`overflow`) rather than growing memory without bound |

## Stage 0 — Specification ✅ (draft)

- [x] `PROTOCOL.md` v1 draft: messages, sessions, reliability, WebSocket + HTTP transports.
- [ ] Conformance vectors in `test/vectors/` (encoded messages, binary layouts, batches, resume
      scenarios as scripted dialogues) — shared with C++/Java.

## Stage 1 — Codec (`src/shared/`)

- [x] Encode/decode messages: text form, binary form with `$bin` placeholders, structural
      validation of every message type (`ProtocolError`).
- [x] Broadcast fast path: shared tail + per-recipient `[2,<seq>,` prefix (`src/server/packet.js`).
- [x] Unit tests (`test/codec.test.js`).
- [ ] HTTP batch encode/decode (JSON array and binary records) — with stage 5.
- [ ] Fuzz test for the decoder.

## Stage 2 — WebSocket server (`src/server/ws/`)

- [x] RFC 6455 upgrade on the `upgrade` event, subprotocol `dxsocket.1` required, `allowRequest`
      hook (Origin checks etc.), foreign paths left to other listeners / destroyed after a timeout.
- [x] Frame parser: masking, fragmentation, control frames, close handshake, UTF-8 validation,
      `maxPayload`; word-at-a-time unmasking.
- [x] Writer: small frames coalesced into one write, large ones via `cork`/`uncork`.
- [x] Tests with Node's built-in `WebSocket` and raw TCP frames (`test/ws.test.js`).
- [ ] Backpressure: react to `bufferedAmount` (slow readers) beyond the session buffer limits.
- [x] Browser smoke test: `bench/browser.test.js` (Playwright, Chromium/Firefox/WebKit), see stage 7.
- [ ] (later) `permessage-deflate` via `node:zlib`.

## Stage 3 — Server core (`src/server/`)

- [x] `Session`: seq counters, outbound buffer with limits, cumulative acks (batched by one shared
      timer), receive counter with duplicate dropping and gap detection, ACTIVE/IDLE/CLOSED,
      heartbeats and expiry on one shared sweep timer, remembered close reasons.
- [x] `HELLO` handling: create / create-with-client-sid (concurrent creates are serialized) /
      resume / mismatch, replacing a half-open WebSocket (4001), retransmission after `WELCOME`.
- [x] `Server`: `new Server(httpServer | port | opts, opts)`, `attach()`, `listen()`, `of(ns)`,
      `use()`, `handle()`, `on('connection')`, `emit/to/in/except/volatile`, `fetchSockets`,
      `socketsJoin/Leave`, `disconnectSockets`, `close()` (CLOSE code 1), `onError` option.
- [x] `Socket`: `id`, `data`, `handshake` (fixed at creation), `conn` (current transport: address,
      headers), `transport`, `connected`/`disconnected`, `on/off/once/onAny`, `emit` (with ack
      callback), `timeout()`, `request()`/`emitWithAck`, `handle()`, `volatile`,
      `join/leave/rooms`, `to/in/except/broadcast`, `disconnect()`; events `suspend`, `resume`,
      `disconnecting`, `disconnect`.
- [x] RPC: `io.handle(name, async (socket, ...args) => result)` / `socket.handle(...)`; return value →
      `REPLY`, thrown `RemoteError` → `FAIL APP` with its message/data, any other error →
      `FAIL INTERNAL` (reported via `onError`, no internals leak); unknown request → `FAIL NO_HANDLER`.
- [x] Rooms: in-memory index per namespace; chained `to()` = union, `except()` = exclusion.
- [x] Integration tests over real WebSockets with a raw protocol client (`test/server.test.js`).
- [ ] `revalidateOnResume`: re-run middlewares with the fresh `HELLO.auth` on resume (`reason: "rejected"`).
- [ ] Extract rooms into an adapter interface (prerequisite for the cluster).
- [ ] `socket.use()` per-event middlewares; dynamic namespaces (`io.of(regex | fn)`).
- [x] `types/server.d.ts`.

## Stage 4 — JS client, WebSocket part (`src/client/`)

- [x] `io(url?, opts)` → `Socket` (`dxsocket/client`); URL path = namespace, `opts.path` = endpoint;
      same code for browser and Node ≥ 22 (global `WebSocket`, overridable via `opts.WebSocket`).
- [x] Client-generated `sid`/`token`, `create` handshake, resume, retransmission after WELCOME,
      ACK batching, duplicate dropping, gap → immediate reconnect.
- [x] Emits before connect / while disconnected are queued and delivered once, in order.
- [x] Reconnection with jittered exponential backoff; heartbeat-timeout detection; `probe()`
      (PING + `probeTimeout`), called automatically on `visibilitychange`, `online`, `pageshow`,
      document `resume`, `navigator.connection` change; immediate reconnect when the probe fails.
- [x] `pagehide`: CLOSE when leaving for good, transport-only close for bfcache, resume on `pageshow`.
- [x] API: `connect/disconnect/connect_error` events, `connected`, `active`, `recovered`, `id`,
      `transport`, `emit` (ack callback), `request()`/`emitWithAck` → Promise rejecting with
      `RemoteError`/`TimeoutError`/`SessionLostError`/`RangeError`, `timeout()`, `handle()`,
      `volatile`, `on/off/once/onAny`, `connect()`, `disconnect()`, `bufferedCount`.
- [x] Session loss (§8.3): unsent messages re-sequenced into the new session; sent-but-unacked events
      dropped and reported via `onDrop` (or resent with `resendUnacked`), their requests rejected.
- [x] Messages over the server's `maxPayload` rejected at emit time (or at WELCOME if queued earlier);
      the server terminates the session on an oversized frame, so a resend loop is impossible.
- [x] End-to-end tests through a failure-injecting TCP proxy (`test/client.test.js`,
      `test/helpers/proxy.js`) and a chaos test (`test/chaos.test.js`).
- [ ] Manager-level socket.io events (`socket.io.on('reconnect_attempt')` etc.) — not planned unless needed.
- [x] Browser test run (stage 7).
- [x] `types/client.d.ts`.

## Stage 5 — HTTP transport

- [x] Shared batch codec (`encodeBatch`/`decodeBatch`: JSON array or binary records).
- [x] Server (`src/server/http.js`): `POST <path>?v=1` intercepted on the HTTP server (other
      request listeners keep working), batch parsing, `wait` hold rules (requests answered / any
      outbound / timeout, `httpWaitMax`), contiguous outbound range with `more`, out-of-order hold
      window, `[WELCOME, CLOSE]` when the session ended during a poll, 400/403/405/413/503, CORS
      option with preflight. HELLO handling shared with WebSocket (`_establish`, `hello.js`).
- [x] Server session state covers HTTP: ACTIVE while a WebSocket is attached or HTTP was used within
      `pingInterval + pingTimeout`; `socket.transport` is `'websocket' | 'http' | null`.
- [x] A failed resume over HTTP does not process the batch (seqs of the lost session).
- [x] Client: emits while the WebSocket is not open go out at once in HTTP batches (same-tick
      batching, ≤ 4 in flight, never the same message in two requests in flight), replies come
      back in the same response (`httpWait`); pushes ride along in responses.
- [x] Client: long-poll fallback after `pollAfter` failed WebSocket attempts (`connect` with
      `transport === 'http'`), the WebSocket keeps being retried and takes over silently.
- [x] Client: HTTP retransmission rules, backoff on failures, resend delay for unacknowledged
      messages, stale responses ignored after a session reset (epoch).
- [x] Client: `disconnect()` / `pagehide` send CLOSE over HTTP (`fetch keepalive` / `sendBeacon`)
      when no WebSocket is open, also while the session-creating request is still in flight.
- [x] Loss detection: only a different `sid` means a lost session; `resumed: false` with our sid is
      the late response of the request that created it.
- [x] Tests: `test/http.test.js` (raw batches), `test/client-http.test.js` (slow and blocked
      WebSocket), mixed-transport chaos scenario in `test/chaos.test.js`.
- [ ] Known edge: if an expired session is resumed concurrently over HTTP and WebSocket, the server
      creates two new sessions; the client converges on the last one (the other expires). Could be
      fixed by letting HELLO carry a fallback client id for re-creation.

## Stage 6 — Reliability and performance

- [x] Chaos test (`test/chaos.test.js`): random kills, stalls (half-open TCP) and probes during
      bidirectional event/request streams; asserts exactly-once in-order delivery and a single session.
- [x] Longer randomized chaos runs outside the regular test suite: `npm run soak -- --duration 600
      --clients 50` (`test/soak.js`): many clients of three flavours (WebSocket + HTTP, flaky
      WebSocket → long polling, WebSocket-only), rooms, broadcasts, RPC both ways, random kills /
      stalls / probes / everyone-offline periods; checks every stream online, then that nothing is
      left on the server. 4 min × 50 clients: no violations, heap flat.
- [x] Scenarios (`test/scenarios.test.js`, page events through a fake `window`/`document`): page
      frozen in the bfcache (within and past `sessionTimeout`), pagehide without bfcache, network
      switch with a half-open old path (`online`), returning to a visible tab, long offline period
      with heavy server traffic, server buffer overflow while offline, client send-buffer limit.
      Server restart and concurrent HTTP + WebSocket start were already covered.
- [x] Benchmarks vs socket.io (`bench/`, own `package.json`, results in `bench/README.md`):
      latency, throughput both ways, broadcast to 1k/10k clients, memory per idle client.
- [x] Optimizations found by profiling: socket writes corked per tick (one `writev` per tick
      instead of a syscall per frame: s→c throughput ×3.3, broadcast CPU per delivery ÷4–5); large payloads written by
      reference instead of being copied next to the frame header (a broadcast's shared tail is
      never copied per recipient); ASCII fast path in `utf8Length`.
- [x] Server `maxBufferedMessages` default 1000 → 10000 and `maxBufferedBytes` 4 → 16 MiB: a
      synchronous burst of more than 1000 emits to a connected client (acks cannot arrive in the
      middle of it) used to end the session.
- [ ] Client-side throughput in Node is bound by the built-in WebSocket (undici); browsers are
      not affected. Revisit if Node clients (bots, services) need more.
- [x] Client `socket.lostReason`: `WELCOME.reason` or the server's CLOSE reason, set with the
      `connect` that has `recovered: false` after a loss (stage 7).

## Stage 7 — Release 0.x

- [x] `README.md` (why, quick start, guide, options, deployment with nginx, differences),
      `MIGRATION.md` (semantic changes, server/client API mapping tables, checklist),
      `examples/chat` (rooms, RPC with `RemoteError`, `recovered`/`lostReason`, offline queue).
- [x] Packaging: `exports` with `types` for `dxsocket` and `dxsocket/client`, `dxsocket/dist/*`;
      `scripts/build.js` (zero-dependency concatenating bundler with checks) →
      `dist/dxsocket.mjs` and `dist/dxsocket.js` (classic script, global `dxsocket`; not `io`,
      so it can coexist with socket.io's client during a migration); `prepack` builds and tests;
      `CHANGELOG.md`; version 0.1.0. Checked by installing the packed tarball into a clean project.
- [x] Hand-written `types/{shared,server,client}.d.ts`, compile-checked by
      `test/types/usage.ts` (`cd bench && npm run typecheck`).
- [x] Real browsers: `bench/browser.test.js` (Playwright; Chromium, Firefox, WebKit): RPC and
      binary, transport reset mid-stream, connection dying while offline, WebSockets blocked
      (HTTP + long polling), leaving the page (beacon + WebSocket CLOSE).
- [x] socket.io and dxsocket on one HTTP server in either order: `bench/coexist.js`.
- [x] CI (`.github/workflows/ci.yml`): tests + build + 30 s soak on Ubuntu/Windows × Node 22/24;
      type check and coexistence; browsers.
- [x] Found in browsers: WebKit does not deliver a WebSocket CLOSE sent during unload, and a
      closing beacon for an expired session created a phantom session on the server. Protocol
      fix (§3.3 "Closing batches", §8.2): a closing batch that fails to resume never creates a
      session (`204`); clients send the beacon on `pagehide` always, before the WebSocket CLOSE.
- [ ] Repository URL / homepage / bugs in `package.json` (needs the public repository).
- [ ] Minified bundle (needs a minifier; dev-only) — gzip of the current bundle is ~18 KB.
- [ ] Typed events (generics like socket.io's `Server<ListenEvents, EmitEvents>`) — later.
- [ ] Playwright's `page.close()` does not run unload handlers to completion in Firefox (and is
      flaky in Chromium), so tab closing is tested by navigating away; check real tab closing
      manually on phones during the Talkvio migration.
- [ ] Publish to npm (by the maintainer).

## Stage 8 — Talkvio migration (first consumer)

- [ ] Backend: `index.js` (server, RPC dispatcher → `io.handle` per `api/*.js` registered once,
      chunks, `joinRoom`), `send.js`, `send.test.js`. During the transition run socket.io
      (`/socket.io`) and dxsocket (`/dxsocket`) side by side on the same HTTP server; `send()`
      emits through both.
- [ ] Session state (`sessionStorage`, user) moves to `socket.data`; client/language/auth go into
      `HELLO.auth` so the `talkvio` handshake RPC and per-request credentials become unnecessary for
      new clients (kept for old ones during the transition).
- [ ] Web: rewrite `App.js:97–476` keeping `TALKVIOAPI`, `TALKVIO_ON/OFF`, `isTalkvioWebsocket()`;
      `TALKVIOAPI` → `socket.request()`; remove the heartbeat watchdog (built-in probe); on
      `connect` with `recovered === false` after the first connect, re-sync state; simplify chunk
      retry logic (chunks survive reconnects).
- [ ] nginx: `location /dxsocket` in `talkvio.conf` and `talkvio-proxy.conf` (WebSocket upgrade +
      plain POST); dev proxy in `scripts/start.js`.
- [ ] Keep `socket.emit("talkvio", {})` on connection while old Android builds are alive.
- [ ] Remove socket.io once old Android/desktop builds are gone.

## Stage 9 — Native clients (general-purpose, Talkvio first)

- [ ] C++: protocol core independent of the network/JSON library + Qt 6 adapter (`QWebSocket`,
      `QJsonDocument`) first; liveness probe on system resume and network change. Then replace
      `talkvio-desktop/src/SocketIoClient` keeping `emitEvent(name, payload[, ack])` /
      `eventReceived`.
- [ ] Java: protocol core + pluggable WebSocket (OkHttp adapter for Android, `java.net.http` for
      plain JVM), JSON via `org.json`; probe on foreground / connectivity change. Then replace usage
      in Talkvio's `TalkvioService` and `TalkvioFirebaseMessagingService`.
- [ ] Separate repositories or subfolders (`clients/cpp`, `clients/java`) — to decide.
- [ ] Both pass the conformance vectors and the chaos suite (the server side is the JS server).

## Later

- Cluster: adapter for cross-node broadcasts, shared session storage so a resume can land on any
  node (or sticky routing by `sid`).
- `permessage-deflate`, streaming HTTP responses, namespace multiplexing, broadcast with
  aggregated replies.
