# Dev tooling: benchmarks, type check, browser tests

Dev-only package (not published, not a dependency of `dxsocket`):

- `npm run bench` — benchmarks against socket.io (below);
- `npm run typecheck` — compiles `test/types/usage.ts` against `types/*.d.ts`;
- `npm run coexist` — socket.io and dxsocket attached to one HTTP server, in either order;
- `npm run browser` — the client bundle in real browsers with Playwright
  (`npx playwright install chromium firefox webkit` once; `BROWSERS=chromium,firefox,webkit`).

# Benchmarks: dxsocket vs socket.io

```
cd bench
npm install
npm run bench                                   # all scenarios, 1000 clients, best of 3
npm run bench -- --sockets 10000 --procs 8 --only memory,broadcast
npm run bench -- --libs dxsocket --only s2c --prof ./prof   # server CPU profiles
```

Options: `--libs dxsocket,socket.io,socket.io-recovery`, `--only latency,c2s,s2c,memory,broadcast`,
`--sockets N` (clients for memory/broadcast), `--procs N` (client processes), `--rounds N`,
`--prof DIR`. Environment: `BENCH_PROF_CLIENT=DIR` (client CPU profiles), `BENCH_CPU_SPLIT=1`
(print user/system CPU of the server), `BENCH_CLIENT_WS=native` (dxsocket client on Node's
built-in WebSocket instead of `ws`).

## Method

- The server runs in its own process; server CPU time (`process.cpuUsage`, user + system) and
  memory are measured there. Clients run in separate processes.
- Both clients use the `ws` package as the WebSocket implementation, so the numbers compare the
  servers and the protocols, not Node's built-in WebSocket against `ws`. socket.io clients use
  `transports: ['websocket']` (no polling phase).
- Each library is used the idiomatic way: dxsocket `handle()` / `request()`, socket.io ack
  callbacks / `emitWithAck()`.
- `socket.io-recovery` is socket.io with `connectionStateRecovery: {}` — the closest socket.io
  gets to dxsocket's session resumption (which is always on and also covers client → server
  messages and replies).
- Scenarios:
  - **latency**: 10 000 sequential request/reply round trips on one connection.
  - **c2s / s2c**: 200 000 small (≈80 B) or 100 000 1 KB events on one connection, sent in
    windows of 1000, each window closed by a request (keeps both libraries within their buffers
    and measures sustained throughput, not queueing).
  - **memory**: server heap/RSS growth per connected idle client (after GC).
  - **broadcast**: `io.emit` of 100 small / 50 1 KB messages to every client; time from the
    first emit until the last client has received all of them.
- Best of N rounds; each round starts a fresh server (except broadcast rounds, which share the
  connected clients).

## Results

Intel Core Ultra 7 265KF, 64 GB, Windows 11, Node v24.16.0, socket.io 4.8.1; everything on
localhost (no network latency). Best of 3 (10k: best of 2).

**1000 clients**

| metric | dxsocket | socket.io | socket.io-recovery |
|---|---:|---:|---:|
| rtt p50 | 34 µs | 41 µs | 30 µs |
| rtt p99 | 111 µs | 118 µs | 115 µs |
| req/s (sequential) | 26,012 | 22,845 | 28,600 |
| c→s small msg/s | 184,181 | 190,022 | 188,802 |
| c→s small server CPU µs/msg | 4.30 | 4.76 | 5.16 |
| c→s 1 KB msg/s | 120,598 | 128,892 | 128,484 |
| c→s 1 KB server CPU µs/msg | 7.80 | 6.41 | 7.03 |
| s→c small msg/s | 679,269 | 187,746 | 169,687 |
| s→c small server CPU µs/msg | 0.78 | 5.63 | 6.09 |
| s→c 1 KB msg/s | 312,910 | 163,309 | 138,238 |
| s→c 1 KB server CPU µs/msg | 2.51 | 6.72 | 8.91 |
| heap per idle client | 7.5 KB | 13.8 KB | 13.8 KB |
| RSS per idle client | 19.7 KB | 31.7 KB | 33.7 KB |
| broadcast small ×100: all delivered | 55 ms | 435 ms | 433 ms |
| broadcast small deliveries/s | 1,824,020 | 229,916 | 230,919 |
| broadcast small server CPU µs/delivery | 1.25 | 5.63 | 4.38 |
| broadcast 1 KB ×50: all delivered | 40 ms | 218 ms | 218 ms |
| broadcast 1 KB deliveries/s | 1,243,428 | 228,860 | 229,277 |
| broadcast 1 KB server CPU µs/delivery | 0.62 | 4.36 | 5.62 |

**10 000 clients**

| metric | dxsocket | socket.io | socket.io-recovery |
|---|---:|---:|---:|
| heap per idle client | 6.6 KB | 12.5 KB | 12.4 KB |
| RSS per idle client | 15.5 KB | 23.6 KB | 19.5 KB |
| broadcast small ×100: all delivered | 578 ms | 4847 ms | 4550 ms |
| broadcast small deliveries/s | 1,730,561 | 206,317 | 219,765 |
| broadcast small server CPU µs/delivery | 1.00 | 5.42 | 5.27 |
| broadcast 1 KB ×50: all delivered | 434 ms | 2465 ms | 2339 ms |
| broadcast 1 KB deliveries/s | 1,151,091 | 202,863 | 213,759 |
| broadcast 1 KB server CPU µs/delivery | 1.22 | 5.53 | 5.31 |

Reading the numbers:

- **Server → client and broadcasts** are where dxsocket is ahead (×3–8): a broadcast is
  serialized once and only the `[2,<seq>,` prefix is per recipient, and all frames written in
  one tick leave in one `writev`.
- **Client → server** is roughly at parity: throughput is bound by the sending client, and server
  CPU per message varies by ±1 µs between runs for both libraries (dxsocket was lower for small
  messages and higher for 1 KB ones in this run). dxsocket does a little more per message
  (sequence check, acknowledgements) for its delivery guarantee. With one client the server is
  mostly idle and its CPU per message is dominated by small socket reads. With 6 client processes
  saturating the server (measured separately, after the frame parser was optimized; the table is
  older) it receives about 530k msg/s of 1 KB against 360k for socket.io, and about 640k small
  msg/s, the same as socket.io.
- **Latency** is the same order for all; on localhost it is dominated by the event loop.
- Run-to-run variation is about ±10%; compare ratios, not absolute values.
