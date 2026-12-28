// Client over the HTTP transport: fast start before the WebSocket, long-poll fallback.

import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { io } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';

let env;
const sockets = [];

afterEach(async () => {
  for (const s of sockets.splice(0)) s.disconnect();
  if (env) await env.close();
  env = null;
});

function client(opts = {}) {
  const s = io(`http://127.0.0.1:${env.port}`, {
    reconnectionDelay: 10,
    reconnectionDelayMax: 20,
    ...opts,
  });
  sockets.push(s);
  return s;
}

async function waitFor(cond, timeout = 3000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

/**
 * A WebSocket that opens only after `delay` ms, or once the `delay` promise resolves (slow
 * handshake on a mobile network).
 * @param {number | Promise<void>} delay
 */
function slowWebSocket(delay) {
  const ready = typeof delay === 'number' ? null : delay;
  return class SlowWebSocket {
    binaryType = 'arraybuffer';
    onopen = null;
    onmessage = null;
    onclose = null;
    onerror = null;
    /** @type {WebSocket | null} */
    real = null;
    closed = false;
    constructor(url, protocol) {
      const open = () => {
        if (this.closed) return;
        const ws = new WebSocket(url, protocol);
        ws.binaryType = this.binaryType;
        ws.onopen = (e) => this.onopen?.(e);
        ws.onmessage = (e) => this.onmessage?.(e);
        ws.onclose = (e) => this.onclose?.(e);
        ws.onerror = (e) => this.onerror?.(e);
        this.real = ws;
      };
      if (ready) ready.then(open);
      else this.timer = setTimeout(open, /** @type {number} */ (delay));
    }
    get readyState() {
      return this.real?.readyState ?? 0;
    }
    get bufferedAmount() {
      return this.real?.bufferedAmount ?? 0;
    }
    send(d) {
      this.real?.send(d);
    }
    close(code) {
      this.closed = true;
      clearTimeout(this.timer);
      this.real?.close(code);
    }
  };
}

/** A WebSocket that always fails (blocked by a proxy). */
class BlockedWebSocket {
  readyState = 0;
  bufferedAmount = 0;
  onclose = null;
  constructor() {
    setTimeout(() => this.onclose?.({ code: 1006 }), 5);
  }
  send() {}
  close() {}
}

describe('client over HTTP', { timeout: 10000 }, () => {
  test('requests are answered over HTTP before the WebSocket is up, then it takes over', async () => {
    env = await startServer({ ackDelay: 10 });
    env.io.handle('sum', (socket, a, b) => ({ sum: a + b, transport: socket.transport }));
    let connections = 0;
    const serverSockets = [];
    env.io.on('connection', (socket) => {
      connections++;
      serverSockets.push(socket);
      socket.emit('welcome', 'hi');
    });
    let openWebSocket;
    const s = client({ WebSocket: slowWebSocket(new Promise((r) => (openWebSocket = r))) });
    const got = [];
    s.on('welcome', (x) => got.push(x));
    const r = await s.request('sum', 2, 3); // the WebSocket is still opening
    assert.deepEqual(r, { sum: 5, transport: 'http' });
    assert.equal(s.connected, false);
    assert.deepEqual(got, ['hi']); // pushes ride along in HTTP responses

    const connected = new Promise((res) => s.once('connect', res));
    openWebSocket();
    await connected;
    assert.equal(s.transport, 'websocket');
    assert.equal(s.recovered, false);
    assert.equal(serverSockets[0].transport, 'websocket');
    serverSockets[0].emit('welcome', 'again');
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, ['hi', 'again']);
    assert.equal(connections, 1);
    assert.deepEqual(await s.request('sum', 1, 1), { sum: 2, transport: 'websocket' });
  });

  test('many emits before connect: one session, in order, nothing duplicated', async () => {
    env = await startServer({ ackDelay: 10 });
    const got = [];
    let connections = 0;
    env.io.on('connection', (socket) => {
      connections++;
      socket.on('n', (n) => got.push(n));
    });
    env.io.handle('echo', (socket, x) => x);
    const s = client({ WebSocket: slowWebSocket(50), autoConnect: false });
    const replies = [];
    for (let i = 0; i < 200; i++) {
      s.emit('n', i);
      if (i % 10 === 0) replies.push(s.request('echo', i));
    }
    s.connect();
    assert.deepEqual(await Promise.all(replies), Array.from({ length: 20 }, (_, i) => i * 10));
    await waitFor(() => got.length === 200 && s.connected);
    await sleep(50);
    assert.deepEqual(got, Array.from({ length: 200 }, (_, i) => i));
    assert.equal(connections, 1);
  });

  test('long-poll fallback when WebSockets are blocked', async () => {
    env = await startServer({ ackDelay: 10, pingInterval: 300, pingTimeout: 300 });
    env.io.handle('who', (socket) => socket.transport);
    const conn = new Promise((r) => env.io.once('connection', r));
    let attempts = 0;
    const s = client({
      WebSocket: class extends BlockedWebSocket {
        constructor() {
          super();
          attempts++;
        }
      },
      pollAfter: 2,
    });
    const errors = [];
    s.on('connect_error', (e) => errors.push(e.message));
    await new Promise((r) => s.once('connect', r));
    assert.equal(s.transport, 'http');
    assert.ok(errors.length >= 2);
    const socket = await conn;
    assert.equal(await s.request('who'), 'http');

    // server pushes arrive through the long poll
    const got = [];
    s.on('push', (x) => got.push(x));
    socket.emit('push', 1);
    await sleep(100);
    socket.emit('push', 2);
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, [1, 2]);
    assert.equal(socket.connected, true);
    await sleep(700); // longer than pingInterval + pingTimeout: polls keep the session active
    assert.equal(socket.connected, true);
    assert.ok(attempts > errors.length, 'the WebSocket keeps being retried');
  });

  test('disconnect() over HTTP ends the server session', async () => {
    env = await startServer();
    const conn = new Promise((r) => env.io.once('connection', r));
    const s = client({ WebSocket: slowWebSocket(10000) });
    s.emit('x');
    const socket = await conn;
    const reason = new Promise((r) => socket.on('disconnect', r));
    s.disconnect();
    assert.equal(await reason, 'client namespace disconnect');
  });

  test('middleware refusal over HTTP → connect_error', async () => {
    env = await startServer();
    env.io.use((socket, next) => next(Object.assign(new Error('denied'), { data: { a: 1 } })));
    const s = client({ WebSocket: slowWebSocket(10000) });
    const failed = s.request('x');
    const [err] = await new Promise((r) => s.once('connect_error', (...a) => r(a)));
    assert.equal(err.message, 'denied');
    assert.deepEqual(err.data, { a: 1 });
    assert.equal(s.active, false);
    s.disconnect();
    await assert.rejects(failed);
  });

  test('binary over HTTP', async () => {
    env = await startServer();
    env.io.handle('len', (socket, buf) => ({ len: buf.length, back: Buffer.from([7, 8]) }));
    const s = client({ WebSocket: slowWebSocket(10000) });
    const r = await s.request('len', new Uint8Array(1000));
    assert.equal(r.len, 1000);
    assert.deepEqual([...r.back], [7, 8]);
  });

  test('long polling: a message of up to maxPayload fits in a request with HELLO', async () => {
    env = await startServer({ maxPayload: 4096 });
    const got = [];
    env.io.on('connection', (socket) => socket.onAny((ev, x) => got.push([ev, x.length ?? x])));
    const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1 });
    const t0 = Date.now();
    await new Promise((r) => s.once('connect', r));
    assert.equal(s.transport, 'http');
    // the first poll is answered at once, not after pingInterval (25 s by default)
    assert.ok(Date.now() - t0 < 2000);
    const big = 'x'.repeat(4096 - 40); // encoded: just under maxPayload
    s.emit('big', big);
    s.emit('small', 1);
    s.emit('big', big); // the next batch: one more near-limit message
    await waitFor(() => got.length === 3);
    assert.deepEqual(got, [['big', big.length], ['small', 1], ['big', big.length]]);
    assert.equal(s.bufferedCount, 0);
  });
});
