// One small interface over dxsocket and socket.io, so every scenario runs the same code. Each
// library is used the idiomatic way: dxsocket `handle()`/`request()`, socket.io ack callbacks
// and `emitWithAck()`. socket.io clients use the WebSocket transport only (no polling start).
// Both clients run on the `ws` package (BENCH_CLIENT_WS=native: dxsocket on Node's WebSocket).

import { createServer } from 'node:http';

/** @typedef {'dxsocket' | 'socket.io' | 'socket.io-recovery'} Lib */

/**
 * @typedef {object} BenchServer
 * @property {number} port
 * @property {(fn: (socket: any) => void) => void} onConnection
 * @property {(socket: any, name: string, fn: (...args: any[]) => void) => void} on
 * @property {(socket: any, name: string, fn: (...args: any[]) => any) => void} handle
 * @property {(socket: any, name: string, ...args: any[]) => Promise<any>} request
 * @property {(name: string, ...args: any[]) => void} broadcast
 * @property {() => number} count connected sockets
 * @property {() => Promise<void>} close
 */

/**
 * @param {Lib} lib
 * @returns {Promise<BenchServer>}
 */
export async function startServer(lib) {
  const http = createServer();
  let srv;
  if (lib === 'dxsocket') {
    const { Server } = await import('../src/server/index.js');
    // generous buffers: the benchmarks push bursts far beyond what an app normally does
    const io = new Server(http, { maxBufferedMessages: 1e6, maxBufferedBytes: 1 << 30 });
    srv = {
      onConnection: (fn) => io.on('connection', fn),
      on: (socket, name, fn) => socket.on(name, fn),
      handle: (socket, name, fn) => socket.handle(name, fn),
      request: (socket, name, ...args) => socket.request(name, ...args),
      broadcast: (name, ...args) => io.emit(name, ...args),
      count: () => io.sockets.sockets.size,
      close: () => new Promise((r) => io.close(() => r())),
    };
  } else {
    const { Server } = await import('socket.io');
    const io = new Server(http, {
      serveClient: false,
      ...(lib === 'socket.io-recovery' ? { connectionStateRecovery: {} } : {}),
    });
    srv = {
      onConnection: (fn) => io.on('connection', fn),
      on: (socket, name, fn) => socket.on(name, fn),
      handle: (socket, name, fn) => socket.on(name, (...args) => {
        const cb = args.pop();
        const v = fn(...args);
        if (v && typeof v.then === 'function') v.then(cb);
        else cb(v);
      }),
      request: (socket, name, ...args) => socket.emitWithAck(name, ...args),
      broadcast: (name, ...args) => io.emit(name, ...args),
      count: () => io.of('/').sockets.size,
      close: () => new Promise((r) => io.close(() => r())),
    };
  }
  await new Promise((r) => http.listen({ port: 0, host: '127.0.0.1', backlog: 8192 }, r));
  srv.port = /** @type {import('node:net').AddressInfo} */ (http.address()).port;
  return srv;
}

/**
 * @typedef {object} BenchClient
 * @property {(name: string, ...args: any[]) => void} emit
 * @property {(name: string, ...args: any[]) => Promise<any>} request
 * @property {(name: string, fn: (...args: any[]) => void) => void} on
 * @property {(name: string, fn: (...args: any[]) => any) => void} handle
 * @property {() => void} close
 */

/**
 * Resolves once connected.
 * @param {Lib} lib
 * @param {number} port
 * @returns {Promise<BenchClient>}
 */
export async function connect(lib, port) {
  const url = `http://127.0.0.1:${port}`;
  if (lib === 'dxsocket') {
    const { io } = await import('../src/client/index.js');
    const s = io(url, {
      lifecycle: false,
      maxBufferedMessages: 1e6,
      maxBufferedBytes: 1 << 30,
      // the same WebSocket client as socket.io-client, so the comparison is about the servers
      ...(process.env.BENCH_CLIENT_WS === 'native' ? {} : { WebSocket: (await import('ws')).default }),
    });
    // a failed attempt is retried by the client itself; give up only if it stops retrying
    await new Promise((resolve, reject) => {
      s.once('connect', resolve);
      s.on('connect_error', (err) => {
        if (!s.active) reject(err);
      });
    });
    return {
      emit: (name, ...args) => s.emit(name, ...args),
      request: (name, ...args) => s.request(name, ...args),
      on: (name, fn) => s.on(name, fn),
      handle: (name, fn) => s.handle(name, fn),
      close: () => s.disconnect(),
    };
  }
  const { io } = await import('socket.io-client');
  const s = io(url, { transports: ['websocket'], forceNew: true, reconnectionAttempts: 20 });
  await new Promise((resolve, reject) => {
    s.once('connect', resolve);
    s.io.once('reconnect_failed', () => reject(new Error('could not connect')));
  });
  return {
    emit: (name, ...args) => s.emit(name, ...args),
    request: (name, ...args) => s.emitWithAck(name, ...args),
    on: (name, fn) => s.on(name, fn),
    handle: (name, fn) => s.on(name, (...args) => {
      const cb = args.pop();
      cb(fn(...args));
    }),
    close: () => s.disconnect(),
  };
}

/** Request/reply plumbing over a child process IPC channel. */
export function ipc(proc) {
  let next = 0;
  const waiting = new Map();
  proc.on('message', (m) => {
    const w = waiting.get(m.id);
    if (!w) return;
    waiting.delete(m.id);
    if (m.error) w.reject(new Error(m.error));
    else w.resolve(m.result);
  });
  return (cmd, args = {}) => new Promise((resolve, reject) => {
    const id = ++next;
    waiting.set(id, { resolve, reject });
    proc.send({ id, cmd, args });
  });
}

/**
 * Serves IPC commands in a child process.
 * @param {Record<string, (args: any) => any>} commands
 */
export function serve(commands) {
  process.on('message', async ({ id, cmd, args }) => {
    try {
      const result = await commands[cmd](args);
      process.send({ id, result });
    } catch (err) {
      process.send({ id, error: err?.stack ?? String(err) });
    }
  });
}

export const now = () => performance.timeOrigin + performance.now();
