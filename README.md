# dxsocket

Realtime events and RPC for Node.js and browsers, with a socket.io-style API and **reliable
sessions**: every event, request and reply is delivered exactly once and in order in both
directions, across reconnects, sleeping phones and network switches. When a session cannot be
restored, you are told so explicitly.

- **Zero dependencies.** Its own RFC 6455 WebSocket server on top of `node:http`; the client uses
  only web APIs (`WebSocket`, `fetch`).
- **Familiar API.** `io()`, `emit`, `on`, acks, `emitWithAck`, rooms, `to()/except()`,
  namespaces, middlewares: most socket.io code ports with small changes. See
  [Migrating from socket.io](MIGRATION.md).
- **Built for mobile.** A backgrounded tab or app keeps its session; on return the client probes
  the connection, resumes and receives everything it missed.
- **Fast first paint.** Messages go over plain HTTP requests until the WebSocket is open, so a
  page can make requests immediately; long polling is the fallback when WebSockets are blocked.
- **Fast.** A broadcast is serialized once for all recipients; 2–8× the server → client
  throughput of socket.io and about half the heap per connection ([benchmarks](bench/README.md)).
- **Simple, documented protocol** ([PROTOCOL.md](PROTOCOL.md)), so other languages can implement
  it (C++ and Java clients are planned).

Requires Node.js ≥ 22 (server and Node client) and any browser with `WebSocket` and `fetch`.

> Status: 0.x — the API may still change before 1.0.

## Why

socket.io's connection state recovery is best-effort: it replays packets the server sent while
the client was away, but messages and acknowledgements that were in flight when a connection died
silently are not tracked by either side, and the application gets no reliable account of what
was lost. On mobile, where tabs are frozen and connections die silently all the time, events go
missing.

dxsocket makes the **session** the unit of delivery, not the connection:

- every reliable message has a sequence number and stays in the sender's buffer until the peer
  acknowledges it; after a reconnect both sides retransmit what the other has not acknowledged,
  and duplicates are dropped;
- the server keeps the session (socket object, rooms, `data`, buffered messages) for
  `sessionTimeout` (2 minutes by default) after the client disappears;
- the client learns the outcome on every reconnect: `socket.recovered` is `true` (nothing was
  lost) or `false` with `socket.lostReason` (`expired`, `overflow`, `server shutting down`, ...).

## Install

```
npm install dxsocket
```

## Quick start

Server:

```js
import { createServer } from 'node:http';
import { Server, RemoteError } from 'dxsocket';

const http = createServer(app); // your Express/Koa/plain handler, or nothing
const io = new Server(http);

io.use(async (socket, next) => {
  const user = await findUserByToken(socket.handshake.auth?.token);
  if (!user) return next(Object.assign(new Error('unauthorized'), { data: { code: 401 } }));
  socket.data.user = user; // lives as long as the session
  next();
});

// RPC: registered once for all sockets; the return value is the reply
io.handle('posts.list', async (socket, { page }) => {
  if (page < 1) throw new RemoteError('bad page', { page }); // the client gets RemoteError
  return db.posts(page);
});

io.on('connection', (socket) => {
  socket.join(`user:${socket.data.user.id}`);
  socket.on('chat', (text) => {
    socket.to('chat').emit('chat', { from: socket.data.user.name, text });
  });
  socket.on('disconnect', (reason) => {
    // the session is over (not just a dropped connection)
  });
});

http.listen(3000);
```

Browser (with a bundler):

```js
import { io } from 'dxsocket/client';

const socket = io({ auth: { token } }); // same origin, endpoint /dxsocket

socket.on('connect', () => {
  if (!socket.recovered) refreshState(); // first connect, or the session was lost
});
socket.on('chat', (msg) => show(msg));

const posts = await socket.request('posts.list', { page: 1 }); // works before the WebSocket is up
socket.emit('chat', 'hello'); // buffered while offline, delivered exactly once
```

Without a bundler, use the prebuilt files from the package (`dist/dxsocket.mjs`, or
`dist/dxsocket.js` for a classic `<script>`, which defines `window.dxsocket`):

```html
<script src="/js/dxsocket.js"></script>
<script>
  const socket = dxsocket.io();
</script>
```

Node.js client (bots, services, tests):

```js
import { io } from 'dxsocket/client';
const socket = io('https://example.com', { auth: { token } });
```

## Guide

### Sessions, connections and recovery

A client socket and its server-side `Socket` represent one **session**. Transports (WebSocket
connections, HTTP requests) come and go underneath it.

| | client | server |
|---|---|---|
| transport lost, session kept | `disconnect` (`transport close`, `ping timeout`, ...) | `suspend` (no `disconnect`) |
| transport back, session resumed | `connect` with `recovered === true` | `resume` |
| session could not be resumed | `connect` with `recovered === false`, `lostReason` | old socket: `disconnect`; new socket: `connection` |
| session ended on purpose | `disconnect` (`io client disconnect` / `io server disconnect`) | `disconnect` (`client namespace disconnect` / `server namespace disconnect`) |

- The server fires `connection` once per session and `disconnect` once, when the session ends
  (client `disconnect()`, `socket.disconnect()`, `sessionTimeout` expired, buffer overflow,
  server shutdown). Between them the socket keeps its rooms and `data`, and messages sent to it
  are buffered.
- `socket.connected` on the server tells whether the client is reachable right now;
  `socket.transport` is `'websocket'`, `'http'` or `null`.
- On the client, emits while disconnected are buffered (`socket.bufferedCount`) and sent after
  reconnecting. Requests stay pending across reconnects.
- If a session is lost, messages the client had not sent yet move to the new session; messages
  that were sent but not acknowledged are dropped (they may or may not have been processed) and
  reported: events to `onDrop`, requests reject with `SessionLostError`. Set
  `resendUnacked: true` to resend them instead (at-least-once).
- `disconnect()` ends the session and tells the server. Closing the page does the same
  (`pagehide`); a page going into the back/forward cache keeps its session and resumes on return.

### Requests (RPC)

```js
// server
io.handle('user.get', async (socket, id) => {
  const user = await db.user(id);
  if (!user) throw new RemoteError('not found', { id });
  return user;
});

// client
try {
  const user = await socket.timeout(5000).request('user.get', 42);
} catch (err) {
  if (err instanceof RemoteError) err.code; // 'APP' (thrown RemoteError), 'NO_HANDLER', 'INTERNAL'
  if (err instanceof TimeoutError) { /* no answer within 5 s */ }
  if (err instanceof SessionLostError) { /* the session ended before the answer */ }
}
```

- Handlers: `io.handle(name, (socket, ...args) => result)` (shared, registered once),
  `socket.handle(name, (...args) => result)` (one socket, takes precedence), or socket.io-style
  `socket.on(name, (...args, ack) => ack(result))`. A request nobody handles fails at once with
  `NO_HANDLER` instead of hanging until a timeout. An `emit` without a callback runs the same handler,
  without a reply (a thrown `RemoteError` is ignored), unless there is an `on()` listener for that
  name. `onAny()` listeners only observe: they do not
  count as handlers.
- A thrown `RemoteError` reaches the caller with its `message`, `data` and code `APP`; any other
  error is reported to the server's `onError` and the caller gets `INTERNAL`.
- `request()` / `emitWithAck()` return a promise of the first reply argument. `emit(name, ...args,
  callback)` also works (with `timeout()` the callback gets `(err, ...args)`).
- Requests work in both directions: the server calls `socket.request(...)`, the client answers
  with `socket.handle(...)`.

### Events, rooms, broadcasting

```js
socket.emit('event', a, b);                       // to one client
io.emit('news', item);                            // everyone in the namespace
io.to('room1').to('room2').except('banned').emit('x');   // union of rooms, minus 'banned'
socket.to('chat').emit('typing', user);           // the room, except the sender
socket.broadcast.emit('joined', user);            // everyone except the sender
socket.join('chat'); socket.leave('chat');
io.in('chat').fetchSockets(); io.in('chat').socketsJoin('all'); io.in('x').disconnectSockets();
socket.volatile.emit('cursor', pos);              // dropped unless deliverable right now
```

Broadcasts are reliable too: a detached client gets them when it resumes. `volatile` messages are
never buffered (use them for cursor positions, typing indicators).

### Binary

`ArrayBuffer`, typed arrays and `Buffer` can appear anywhere in the arguments; they travel as raw
bytes, not base64. The server receives `Buffer`, the client `Uint8Array`. The maximum message
size is `maxPayload` (1 MiB by default); files go with `upload()`, see below. A large message on a slow connection
may take longer than the heartbeat timeout: a transfer that makes progress is never treated as a dead connection.

### Files

```js
// client: a File / Blob of any size (or bytes)
const up = socket.upload('avatar', file, {
  meta: { crop: [0, 0, 100, 100] },
  onProgress: (loaded, total) => bar.set(loaded / total),
  signal, // AbortSignal: cancels
});
const { url } = await up; // what the handler has returned; RemoteError if it refused

// server
io.handleUpload('avatar', {
  dir: '/data/uploads',                       // unfinished files; best on the disk where they go in the end
  maxSize: 50e6,                              // 100 MiB by default
  owner: (socket) => socket.data.user?.id,    // only the same user can continue an upload
  check: (socket, { size, meta }) => {        // before the first byte
    if (!socket.data.user) throw new RemoteError('log in first');
  },
}, async (socket, { path, size, meta }) => {  // the complete file
  await rename(path, target);                 // take it or read it: afterwards it is deleted
  return { url };
});
```

- The file goes in parts over HTTP, next to the messages: other requests stay fast, and neither side keeps the file
  in memory. The size of the parts follows the speed of the network (128 KiB – 8 MiB).
- After a lost connection, a lost session or a restart of the server the upload goes on from where it stopped. To
  continue it after a reload of the page keep `up.id` and pass it as `id` with the same file.
- `meta` and the name of a file are what the client says: check the content.
- The handler runs once per upload. Only if the server goes down while it is running does it run again after the restart.
- Up to `maxUploads` (3) files go at the same time, the others wait.
- A proxy in front must let bodies of 8 MiB through (nginx: `client_max_body_size`), smaller limits only cost
  speed. `proxy_request_buffering off` lets interrupted parts count.

### Namespaces and middlewares

```js
const admin = io.of('/admin');
admin.use((socket, next) => (socket.data.user?.admin ? next() : next(new Error('forbidden'))));
admin.on('connection', (socket) => { /* ... */ });

const socket = io('/admin', { auth: { token } }); // client: the URL path is the namespace
```

Each namespace a client connects to is a separate session with its own WebSocket. Middlewares
run once per session (not on resume); a refusal reaches the client as `connect_error` with
`err.message` and `err.data`, and the client does not retry. If the reason is temporary, say so with
`retryAfter` (ms), and the client keeps trying without losing what it has buffered:

```js
io.use(async (socket, next) => {
  try {
    socket.data.user = await findUser(socket.handshake.auth?.token);
    next();
  } catch (err) { // the database is down, not a bad token
    next(Object.assign(new Error('try again later'), { retryAfter: 1000 }));
  }
});
```

The usual backoff is added to `retryAfter`, so that clients refused together do not all come back at the same
moment. A middleware that never calls `next()` is a temporary refusal after `middlewareTimeout`.

### Transports and mobile

- **HTTP first.** Until the WebSocket is open (page start, reconnects), messages are sent as HTTP
  POST batches, and requests are answered in the same HTTP response; the answers of slow requests
  follow without delaying the others. The WebSocket takes over without duplicates as soon as it is up.
- **Long polling.** After `pollAfter` (3) failed WebSocket attempts in a row, or `pollTimeout` (5 s)
  without an open WebSocket, the client connects over long polling (`socket.transport === 'http'`) and
  keeps retrying the WebSocket.
- **Liveness.** When the page becomes visible, comes back from the bfcache, or the network
  changes (`online`), the client sends a probe and reconnects at once if the connection is dead
  instead of waiting for the heartbeat. Native wrappers (WebView, Capacitor, Electron) can call
  `socket.probe()` when the app returns to the foreground.
- **Sleeping.** An open connection costs a phone battery even when nothing happens: every heartbeat turns
  the radio on. An app in the background can call `socket.pause()`: the client finishes what it is doing,
  gives up the connection and keeps the session. `socket.resume()` connects at once and receives what has
  been waiting (within `sessionTimeout`; later it is a new session).
- Use `http: false` to use the WebSocket only.

## Options

Server (`new Server(httpServer, options)`) — see [types/server.d.ts](types/server.d.ts):

| option | default | |
|---|---|---|
| `path` | `/dxsocket` | endpoint path |
| `pingInterval` / `pingTimeout` | 25000 / 20000 | heartbeat, ms |
| `sessionTimeout` | 120000 | how long a session waits for its client, ms |
| `middlewareTimeout` | 15000 | ms the middlewares of a new session may take; then the client is refused temporarily and tries again |
| `maxPayload` | 1 MiB | max message size |
| `maxBufferedMessages` / `maxBufferedBytes` | 10000 / max(16 MiB, 4 × `maxPayload`) | unacknowledged messages per session; exceeding them ends the session |
| `cors` | off | `{ origin, credentials }` for cross-origin HTTP transport |
| `allowRequest` | — | `(req) => boolean \| Promise<boolean>`, e.g. an Origin check |
| `onError` | `console.error` | errors thrown by your handlers |

Client (`io(url, options)`) — see [types/client.d.ts](types/client.d.ts):

| option | default | |
|---|---|---|
| `path` | `/dxsocket` | endpoint path |
| `auth` | — | object or (async) function, sent on every connection attempt and with every HTTP request |
| `query` | — | extra URL query parameters |
| `autoConnect` | `true` | |
| `reconnection`, `reconnectionAttempts` | `true`, `Infinity` | WebSocket attempts; when they are used up, the client stays connected only while long polling works |
| `reconnectionDelay` / `reconnectionDelayMax` / `randomizationFactor` | 1000 / 5000 / 0.5 | backoff |
| `http` | `true` | HTTP transport before the WebSocket and as fallback |
| `pollAfter` | 3 | failed WebSocket attempts before long polling |
| `pollTimeout` | 5000 | ms without an open WebSocket before long polling |
| `resendUnacked` | `false` | after a session loss, resend sent-but-unacknowledged messages |
| `onDrop` | — | `(events) => void`: events dropped after a session loss |
| `maxBufferedMessages` / `maxBufferedBytes` | 10000 / 64 MiB | outbound buffer limits (`emit` throws `RangeError` beyond) |
| `maxUploads` | 3 | files uploaded at the same time |
| `withCredentials` | `false` | cookies with cross-origin HTTP requests |
| `WebSocket` | `globalThis.WebSocket` | custom implementation (e.g. `ws` in older runtimes) |

## Deployment

Behind nginx, pass both WebSocket upgrades and plain requests to Node:

```nginx
location /dxsocket {
    proxy_pass http://127.0.0.1:3000;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $connection_upgrade;  # map $http_upgrade $connection_upgrade { default upgrade; '' close; }
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_read_timeout 60s;   # > pingInterval + pingTimeout, and > httpWaitMax for long polls
    proxy_buffering off;
    client_max_body_size 9m;       # uploads: parts of up to 8 MiB
    proxy_request_buffering off;
}
```

- `socket.handshake.address` is the address of the TCP peer (the proxy); read
  `socket.handshake.headers['x-forwarded-for']` when you trust your proxy.
- One process for now: sessions live in memory. A cluster adapter (shared sessions, cross-node
  broadcasts) is planned.
- `io.close()` ends every session with "server shutting down"; clients reconnect and get new
  sessions (`recovered === false`, `lostReason === 'server shutting down'`).

## Differences from socket.io

The core API is the same; the main differences (details and a mapping table in
[MIGRATION.md](MIGRATION.md)):

- server `disconnect` fires when the session ends, not on every dropped connection
  (`suspend`/`resume` report those);
- `connection` fires once per session, so `socket.recovered` on the server is always `false`;
- `request()` / `io.handle()` for RPC, with remote errors (`RemoteError`) and fail-fast
  `NO_HANDLER`;
- broadcasts with acknowledgements, `serverSideEmit`, adapters and the Redis/cluster ecosystem are
  not available (yet);
- not wire-compatible: a socket.io client cannot talk to a dxsocket server, and vice versa.

## Development

```
npm test                 # unit, integration, chaos and scenario tests
npm run soak -- --duration 600 --clients 50   # long randomized failure run
npm run build            # dist/dxsocket.mjs and dist/dxsocket.js
node examples/chat/server.js                  # example (after npm run build)

cd bench && npm install  # dev tooling
npm run bench            # benchmarks vs socket.io
npm run typecheck        # checks types/*.d.ts
npm run coexist          # socket.io and dxsocket on one HTTP server
npx playwright install chromium firefox webkit && BROWSERS=chromium,firefox,webkit npm run browser
```

See [CLAUDE.md](CLAUDE.md) for the project rules and [PLAN.md](PLAN.md) for the roadmap.

## License

MIT
