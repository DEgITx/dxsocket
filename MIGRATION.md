# Migrating from socket.io

dxsocket keeps the core of the socket.io v4 API, so most application code moves over with
import changes. What differs is mostly **semantics**: dxsocket tracks sessions, not connections,
and delivers everything within a session exactly once. Read "Semantic changes" before porting;
the tables after it map the API.

The protocols are not compatible: socket.io clients cannot talk to a dxsocket server. To migrate
without breaking old clients (mobile apps that update slowly), run both on the same HTTP server
for a while — they use different paths (`/socket.io` and `/dxsocket`) and can be attached in any
order (`bench/coexist.js` checks this).

## Semantic changes

### `disconnect` on the server means "session ended"

In socket.io, a server socket disconnects whenever its connection drops, and a reconnect is a new
socket (unless connection state recovery succeeds). In dxsocket, the server socket lives as long
as the **session**: a dropped connection only fires `suspend`, the client's return fires
`resume`, and `disconnect` fires once, when the session really ends:

| reason | when |
|---|---|
| `client namespace disconnect` | the client called `disconnect()` or closed the page |
| `server namespace disconnect` | `socket.disconnect()` on the server |
| `session timeout` | the client did not come back within `sessionTimeout` (default 2 min) |
| `buffer overflow` | more than `maxBufferedMessages`/`maxBufferedBytes` unacknowledged messages |
| `server shutting down` | `io.close()` |

So:

- code in `disconnect` handlers (presence, cleanup) runs once per session, not on every network
  blip — usually what you wanted all along; use `suspend`/`resume` if you need "currently
  reachable" (or `socket.connected`);
- `connection` fires once per session; rooms joined and `socket.data` set there persist across
  reconnects. There is nothing to restore by hand.

### The client learns whether state survived

`connect` fires on every (re)connection. Check `socket.recovered`:

```js
socket.on('connect', () => {
  if (socket.recovered) return;   // same session: nothing was missed
  reloadState();                  // first connect, or the session was lost
  console.log(socket.lostReason); // undefined on the first connect; 'expired', 'overflow', ...
});
```

In socket.io, code often refetches everything on each `connect` because events may have been
lost. With dxsocket, refetch only when `recovered` is `false`.

`socket.id` is the session id: it stays the same across reconnects and changes only when a
session is lost.

### Requests do not need retries

A request (`emit` with a callback, `emitWithAck`, `request`) stays pending across reconnects and
is answered exactly once. Do **not** retry requests at the application level after a reconnect
(and socket.io's `retries` option has no counterpart): a retry would execute the request twice.
A request rejects only with:

- `RemoteError` — the handler threw (`code: 'APP'`), nothing handles it (`'NO_HANDLER'`, returned
  at once instead of timing out), or the handler crashed (`'INTERNAL'`);
- `TimeoutError` — only if you set `timeout(ms)`;
- `SessionLostError` — the session ended before the answer; it may or may not have been
  executed.

### Errors travel as errors

Instead of the usual socket.io pattern of acknowledging with an error object:

```js
// socket.io
socket.on('user.get', async (id, cb) => {
  try { cb({ ok: true, user: await db.user(id) }); }
  catch (e) { cb({ ok: false, error: e.message }); }
});
```

register a handler and throw:

```js
// dxsocket: once, for all sockets
io.handle('user.get', async (socket, id) => {
  const user = await db.user(id);
  if (!user) throw new RemoteError('not found', { id }); // → client: RemoteError, code 'APP'
  return user;                                             // → client: resolved value
});
```

The socket.io style (`socket.on(name, (...args, cb) => cb(result))`) keeps working, so this can
be done gradually.

### Emits while offline are delivered, once

socket.io buffers client emits while disconnected but loses messages that were in flight when a
connection died. dxsocket buffers both (up to `maxBufferedMessages`, `emit` throws `RangeError`
beyond) and delivers them in order. If the session itself is lost, unsent messages move to the
new session; sent-but-unacknowledged ones are dropped and reported (`onDrop`,
`SessionLostError`) unless you set `resendUnacked: true`.

### Transports

There is no Engine.IO layer and no transport upgrade. The client sends messages over HTTP until
its WebSocket is open (so the first requests do not wait for it), then uses the WebSocket; long
polling is used only after repeated WebSocket failures. `transports: ['websocket']` becomes
`http: false`.

## Server API

| socket.io | dxsocket |
|---|---|
| `import { Server } from 'socket.io'` | `import { Server } from 'dxsocket'` |
| `new Server(httpServer, opts)` / `new Server(port)` | same |
| `path: '/socket.io'` | `path` (default `/dxsocket`) |
| `pingInterval`, `pingTimeout` | same |
| `maxHttpBufferSize` | `maxPayload` (default 1 MiB, applies to every message) |
| `connectionStateRecovery: { maxDisconnectionDuration }` | always on: `sessionTimeout` |
| `cors: { origin, credentials }` | same (only for the HTTP transport) |
| `allowRequest(req, cb)` | `allowRequest(req) => boolean \| Promise<boolean>` |
| `transports`, `allowUpgrades`, `serveClient`, `adapter`, `parser` | — |
| `io.on('connection', fn)` | same (once per session) |
| `io.use((socket, next) => ...)` | same (once per session, also `async`) |
| `io.of('/ns')` | same; dynamic namespaces (`io.of(/regex/)`) — not yet |
| `io.emit`, `io.to(r).emit`, `io.in`, `io.except` | same |
| `io.timeout(ms).emit(ev, cb)` (broadcast acks) | — (throws) |
| `io.fetchSockets()`, `socketsJoin`, `socketsLeave`, `disconnectSockets` | same (returns the real sockets) |
| `io.serverSideEmit`, `io.local` across nodes | — (single process; `local` accepted) |
| `io.engine.clientsCount` | `io.sockets.sockets.size` |
| `io.close()` | same |
| — | `io.handle(name, (socket, ...args) => result)` |

| socket.io `Socket` | dxsocket `Socket` |
|---|---|
| `socket.id` | same (session id) |
| `socket.handshake.{headers,query,auth,address,time,issued,url,secure}` | same (from the session's first connection) |
| `socket.conn.transport.name` | `socket.transport` (`'websocket'`, `'http'`, `null`) |
| `socket.conn.remoteAddress` | `socket.conn.address` (current transport) |
| `socket.data`, `socket.rooms` | same |
| `socket.connected` | client reachable right now |
| `socket.recovered` | always `false` (`connection` is not fired on resume) |
| `socket.emit(ev, ...args)` | same |
| `socket.emit(ev, ...args, cb)`, `socket.timeout(ms).emit(...)` | same |
| `socket.emitWithAck(ev, ...args)` | same; also `socket.request()` |
| `socket.on(ev, (...args, cb) => ...)` | same; or `io.handle` / `socket.handle` |
| `socket.join`, `leave`, `to`, `in`, `except`, `broadcast` | same |
| `socket.volatile.emit` | same |
| `socket.compress(bool)` | accepted, no effect |
| `socket.onAny`, `prependAny`, `offAny`, `listenersAny` | same, but `onAny` does not answer requests: one without a handler or `on()` listener fails with `NO_HANDLER` |
| `socket.onAnyOutgoing` and friends | — |
| `socket.use((packet, next) => ...)` | — (planned) |
| `socket.disconnect(close)` | `socket.disconnect()` (ends the session) |
| `disconnect` event | fires when the session ends (see above) |
| — | `suspend` / `resume` events |

## Client API

| socket.io-client | dxsocket |
|---|---|
| `import { io } from 'socket.io-client'` | `import { io } from 'dxsocket/client'` |
| `<script src="/socket.io/socket.io.js">` → `io()` | `<script src="dxsocket.js">` → `dxsocket.io()` (serve `dist/dxsocket.js` yourself) |
| `io(url, { path, auth, query })` | same (`auth` may be an async function) |
| `reconnection`, `reconnectionAttempts`, `reconnectionDelay`, `reconnectionDelayMax`, `randomizationFactor` | same |
| `timeout` | same (connection attempt) |
| `autoConnect` | same |
| `transports: ['websocket']` | `http: false` |
| `withCredentials` | same |
| `extraHeaders` | — (use `auth` or `query`) |
| `forceNew`, `multiplex` | every `io()` call is a separate socket |
| `ackTimeout`, `retries` | `socket.timeout(ms)` per call; no retries needed |
| `socket.id`, `connected`, `disconnected`, `active` | same (`id` is stable within a session) |
| `socket.recovered` | same, reliable; plus `socket.lostReason` |
| `socket.connect()`, `open()`, `disconnect()`, `close()` | same (`disconnect()` ends the session) |
| `socket.emit`, `send`, `timeout`, `volatile`, `emitWithAck` | same; also `socket.request()` |
| `socket.on(ev, (...args, cb) => ...)` | same; or `socket.handle(name, fn)` |
| `socket.onAny` & co. | same (does not answer requests, see the server table) |
| `socket.sendBuffer` | `socket.bufferedCount` |
| `connect`, `connect_error`, `disconnect` events | same; `disconnect` reasons: `io server disconnect`, `io client disconnect`, `ping timeout`, `transport close`, `transport error`, or the server's close reason |
| `socket.io.on('reconnect_attempt' \| 'reconnect' \| ...)` (Manager) | — (use `connect_error` / `connect`) |
| — | `socket.probe()`: check the connection now (app returned to the foreground) |

## Checklist

1. Server: swap the import, add `/dxsocket` to your proxy config (WebSocket upgrade and plain
   requests, see README → Deployment), keep socket.io running for old clients.
2. Move ack-style handlers to `io.handle` (optional, can be gradual); throw `RemoteError` for
   expected failures.
3. Review `disconnect` handlers: they now run once per session.
4. Remove reconnect bookkeeping: rejoining rooms, restoring `socket.data`, app-level request
   retries, "resync everything on connect" (keep it only for `!socket.recovered`).
5. Client: swap the import, replace `transports` with `http`, Manager events with socket events.
6. Behind a proxy, read the client IP from `socket.handshake.headers['x-forwarded-for']`.
