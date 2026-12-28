// Large messages on slow connections: slow is not dead (PROTOCOL.md §3.2 "Fragments", §3.3
// "Timeouts", §7 "Large messages"). Every transfer here takes longer than the silence limit.

import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { io } from '../src/client/index.js';
import { decode, joinFragments } from '../src/shared/codec.js';
import { SUBPROTOCOL, T } from '../src/shared/constants.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

const SIZE = 1_000_000;
const RATE = 500_000; // bytes/s: 2 s per message
/** Silence limit 800 ms, progress ACKs every 200 ms. */
const TIMERS = { pingInterval: 400, pingTimeout: 400, maxPayload: 2_000_000 };

class BlockedWebSocket {
  constructor() {
    throw new Error('blocked');
  }
}

async function waitFor(cond, timeout = 10000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

/** Runs `fn` with a connected client behind a slow proxy; every test has its own environment. */
async function withSlowLink(clientOpts, fn) {
  const env = await startServer(TIMERS);
  const proxy = await startProxy(env.port);
  const conn = new Promise((r) => env.io.once('connection', r));
  const s = io(`http://127.0.0.1:${proxy.port}`, {
    reconnectionDelay: 20, reconnectionDelayMax: 50, ...clientOpts,
  });
  try {
    const disconnects = [];
    s.on('disconnect', (reason) => disconnects.push(reason));
    await new Promise((r) => s.once('connect', r));
    const socket = await conn;
    const got = [];
    socket.on('big', (b) => got.push(b.length));
    s.on('big', (b) => got.push(b.length));
    proxy.throttle(RATE);
    await fn({ s, socket, proxy, got, disconnects });
  } finally {
    s.disconnect();
    await proxy.close();
    await env.close();
  }
}

describe('slow link', { concurrency: true }, () => {
  test('upload over the WebSocket', () => withSlowLink({ http: false }, async (t) => {
    t.s.emit('big', new Uint8Array(SIZE));
    await waitFor(() => t.got.length > 0);
    assert.deepEqual(t.got, [SIZE]);
    assert.deepEqual(t.disconnects, []);
    assert.ok(t.proxy.bytes.up < SIZE * 1.1, `sent once (${t.proxy.bytes.up} bytes)`);
  }));

  test('download over the WebSocket', () => withSlowLink({ http: false }, async (t) => {
    t.socket.emit('big', Buffer.alloc(SIZE));
    await waitFor(() => t.got.length > 0);
    assert.deepEqual(t.got, [SIZE]);
    assert.deepEqual(t.disconnects, []);
    assert.ok(t.proxy.bytes.down < SIZE * 1.1, `sent once (${t.proxy.bytes.down} bytes)`);
  }));

  for (const dir of ['upload', 'download']) {
    test(`probe() during ${dir} keeps the connection`, () => withSlowLink({ probeTimeout: 600 }, async (t) => {
      if (dir === 'upload') t.s.emit('big', new Uint8Array(SIZE));
      else t.socket.emit('big', Buffer.alloc(SIZE));
      await sleep(300);
      t.s.probe();
      await waitFor(() => t.got.length > 0);
      assert.deepEqual(t.got, [SIZE]);
      assert.deepEqual(t.disconnects, []);
    }));

    test(`a connection that dies during ${dir} is still detected`, () => withSlowLink({ http: false }, async (t) => {
      if (dir === 'upload') t.s.emit('big', new Uint8Array(SIZE));
      else t.socket.emit('big', Buffer.alloc(SIZE));
      await sleep(500);
      const at = Date.now();
      t.proxy.stall(5000);
      t.proxy.throttle(0);
      await waitFor(() => t.disconnects.length > 0);
      assert.ok(Date.now() - at < 2500, 'detected by the silence limit');
      await waitFor(() => t.got.length > 0);
      await sleep(100);
      assert.deepEqual(t.got, [SIZE]);
      assert.equal(t.s.recovered, true);
    }));

    test(`${dir} over HTTP takes longer than \`timeout\``, () => withSlowLink(
      { WebSocket: BlockedWebSocket, pollAfter: 1, timeout: 500 },
      async (t) => {
        assert.equal(t.s.transport, 'http');
        if (dir === 'upload') t.s.emit('big', new Uint8Array(SIZE));
        else t.socket.emit('big', Buffer.alloc(SIZE));
        await waitFor(() => t.got.length > 0);
        assert.deepEqual(t.got, [SIZE]);
        assert.deepEqual(t.disconnects, []);
      },
    ));
  }
});

describe('fragments', () => {
  /** Connects, receives everything the server emits in `send`, as raw WebSocket messages. */
  async function receive(hello, send, count) {
    const env = await startServer();
    try {
      env.io.on('connection', send);
      const ws = new WebSocket(env.url, SUBPROTOCOL);
      ws.binaryType = 'arraybuffer';
      const raw = [];
      ws.onmessage = (e) => raw.push(typeof e.data === 'string' ? e.data : new Uint8Array(e.data));
      ws.onopen = () => ws.send(JSON.stringify([T.HELLO, hello]));
      await waitFor(() => raw.length >= count);
      await sleep(30);
      ws.close();
      return raw.slice(1); // without WELCOME
    } finally {
      await env.close();
    }
  }
  const text = 'aж😀'.repeat(6000);
  const bin = new Uint8Array(50000).map((_, i) => i);
  const send = (socket) => {
    socket.emit('t', text);
    socket.emit('small', 1);
    socket.emit('b', { x: Buffer.from(bin) });
  };

  test('large messages are split when the client supports it', async () => {
    const raw = await receive({ fragments: true }, send, 9);
    const msgs = [];
    let parts = [];
    for (const m of raw) {
      if (typeof m === 'string') {
        assert.equal(parts.length, 0, 'not inside another message');
        msgs.push(decode(m));
        continue;
      }
      assert.ok(m[0] === 0x02 || m[0] === 0x03);
      assert.ok(m.length <= 1 + 16384);
      if (m[0] === 0x02) assert.equal(m.length, 1 + 16384);
      parts.push(m.subarray(1));
      if (m[0] === 0x03) {
        msgs.push(decode(joinFragments(parts, parts.reduce((n, p) => n + p.length, 0))));
        parts = [];
      }
    }
    assert.deepEqual(msgs, [[T.EVENT, 1, 't', text], [T.EVENT, 2, 'small', 1], [T.EVENT, 3, 'b', { x: bin }]]);
  });

  test('and sent whole when it does not', async () => {
    const raw = await receive({}, send, 4);
    assert.deepEqual(raw.map((m) => decode(m)),
      [[T.EVENT, 1, 't', text], [T.EVENT, 2, 'small', 1], [T.EVENT, 3, 'b', { x: bin }]]);
  });
});
