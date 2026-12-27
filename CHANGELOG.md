# Changelog

## 0.1.0 — unreleased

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
