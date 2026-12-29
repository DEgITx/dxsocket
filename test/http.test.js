import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { RawClient, newId, sleep, startServer } from './helpers/raw-client.js';
import { decodeBatch, encode, encodeBatch } from '../src/shared/codec.js';
import { T } from '../src/shared/constants.js';

let env;

async function setup(opts) {
  env = await startServer({ ackDelay: 10, ...opts });
  env.httpUrl = `http://127.0.0.1:${env.port}${env.io.opts.path}?v=1`;
  return env;
}

afterEach(async () => {
  if (env) await env.close();
  env = null;
});

/**
 * POSTs a batch; returns status and decoded messages.
 * @param {unknown[][]} msgs
 */
async function post(msgs, { url = env.httpUrl, raw } = {}) {
  const { body, binary } = encodeBatch(msgs.map((m) => encode(m)));
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': binary ? 'application/octet-stream' : 'text/plain;charset=UTF-8' },
    body: raw ?? body,
  });
  if (res.status !== 200) return { status: res.status, text: await res.text() };
  const isBinary = res.headers.get('content-type').startsWith('application/octet-stream');
  const data = isBinary ? new Uint8Array(await res.arrayBuffer()) : await res.text();
  return { status: 200, msgs: decodeBatch(data) };
}

const ids = () => ({ sid: newId(), token: newId() });
const nextConnection = () => new Promise((r) => env.io.once('connection', r));

describe('HTTP transport', () => {
  test('creates a session and answers requests in one round trip', async () => {
    await setup();
    env.io.handle('posts', async (socket, q) => {
      await sleep(20);
      return { page: q.page };
    });
    let connections = 0;
    const conn = nextConnection();
    env.io.on('connection', (s) => {
      connections++;
      s.emit('hi', 1);
    });
    const { sid, token } = ids();
    const r = await post([
      [T.HELLO, { sid, token, create: true, ack: 0, wait: 2000 }],
      [T.REQUEST, 1, 'posts', { page: 2 }],
    ]);
    assert.equal(r.status, 200);
    const [welcome, ...rest] = r.msgs;
    assert.equal(welcome[0], T.WELCOME);
    assert.equal(welcome[1].sid, sid);
    assert.equal(welcome[1].resumed, false);
    assert.equal(welcome[1].ack, 1);
    assert.deepEqual(rest, [[T.EVENT, 1, 'hi', 1], [T.REPLY, 2, 1, { page: 2 }]]);
    const socket = await conn;
    assert.equal(connections, 1);
    assert.equal(socket.transport, 'http');
    assert.equal(socket.connected, true);
    assert.equal(socket.conn.transport, 'http');
  });

  test('wait 0 answers at once; a long poll gets the reply later', async () => {
    await setup();
    env.io.handle('slow', async () => {
      await sleep(80);
      return 'done';
    });
    const { sid, token } = ids();
    const t0 = Date.now();
    const a = await post([[T.HELLO, { sid, token, create: true, ack: 0 }], [T.REQUEST, 1, 'slow']]);
    assert.ok(Date.now() - t0 < 60);
    assert.deepEqual(a.msgs.slice(1), []);
    const b = await post([[T.HELLO, { sid, token, ack: 0, wait: 2000 }]]);
    assert.deepEqual(b.msgs.slice(1), [[T.REPLY, 1, 1, 'done']]);
    // acknowledged with the next HELLO: nothing left
    const c = await post([[T.HELLO, { sid, token, ack: 1 }]]);
    assert.deepEqual(c.msgs.slice(1), []);
  });

  test('long poll returns as soon as the server emits, or after wait', async () => {
    await setup();
    const conn = nextConnection();
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const socket = await conn;
    const t0 = Date.now();
    const empty = await post([[T.HELLO, { sid, token, ack: 0, wait: 100 }]]);
    assert.ok(Date.now() - t0 >= 95);
    assert.deepEqual(empty.msgs.slice(1), []);
    setTimeout(() => socket.emit('push', 'x'), 50);
    const r = await post([[T.HELLO, { sid, token, ack: 0, wait: 5000 }]]);
    assert.deepEqual(r.msgs.slice(1), [[T.EVENT, 1, 'push', 'x']]);
  });

  test('out-of-order requests are held and accepted in sequence; duplicates dropped', async () => {
    await setup();
    const order = [];
    env.io.handle('n', (socket, n) => {
      order.push(n);
      return n;
    });
    let events = 0;
    env.io.on('connection', (s) => s.on('e', () => events++));
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const second = post([[T.HELLO, { sid, token, ack: 0, wait: 2000 }], [T.REQUEST, 2, 'n', 2]]);
    await sleep(30);
    assert.deepEqual(order, []);
    const first = await post([[T.HELLO, { sid, token, ack: 0, wait: 2000 }], [T.REQUEST, 1, 'n', 1]]);
    const r2 = await second;
    assert.deepEqual(order, [1, 2]);
    assert.equal(first.msgs[0][1].ack, 2);
    assert.ok(r2.msgs.some((m) => m[0] === T.REPLY && m[2] === 2));
    await post([[T.HELLO, { sid, token, ack: 0 }], [T.EVENT, 3, 'e'], [T.EVENT, 3, 'e']]);
    await post([[T.HELLO, { sid, token, ack: 0 }], [T.EVENT, 3, 'e']]);
    assert.equal(events, 1);
  });

  test('HTTP and WebSocket share the session', async () => {
    await setup();
    const conn = nextConnection();
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }], [T.EVENT, 1, 'x']]);
    const socket = await conn;
    const ws = await RawClient.connect(env.url);
    const welcome = await ws.hello({ sid, token, create: true, ack: 0 });
    assert.equal(welcome[1].resumed, true);
    assert.equal(welcome[1].ack, 1);
    assert.equal(socket.transport, 'websocket');
    socket.emit('push', 1);
    assert.deepEqual(await ws.next(), [T.EVENT, 1, 'push', 1]);
    // an HTTP request while the WebSocket is attached neither detaches it nor loses anything
    const r = await post([[T.HELLO, { sid, token, ack: 0 }], [T.EVENT, 2, 'y']]);
    assert.equal(r.msgs[0][1].ack, 2);
    assert.deepEqual(r.msgs.slice(1), [[T.EVENT, 1, 'push', 1]]);
    assert.equal(socket.transport, 'websocket');
    ws.close();
  });

  test('binary batches in both directions', async () => {
    await setup();
    const got = [];
    env.io.on('connection', (s) => s.on('file', (d) => {
      got.push(d);
      s.emit('back', Buffer.from('ok'));
    }));
    const { sid, token } = ids();
    const r = await post([
      [T.HELLO, { sid, token, create: true, ack: 0, wait: 1000 }],
      [T.EVENT, 1, 'file', new Uint8Array([1, 2, 3])],
    ]);
    assert.ok(Buffer.isBuffer(got[0]));
    assert.deepEqual([...got[0]], [1, 2, 3]);
    const back = r.msgs.find((m) => m[0] === T.EVENT);
    assert.equal(Buffer.from(back[3]).toString(), 'ok');
  });

  test('CLOSE in a batch ends the session; server disconnect reaches a pending poll', async () => {
    await setup();
    let conn = nextConnection();
    let { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    let socket = await conn;
    const reason = new Promise((r) => socket.on('disconnect', r));
    await post([[T.HELLO, { sid, token, ack: 0 }], [T.CLOSE, 0, '']]);
    assert.equal(await reason, 'client namespace disconnect');

    conn = nextConnection();
    ({ sid, token } = ids());
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    socket = await conn;
    const poll = post([[T.HELLO, { sid, token, ack: 0, wait: 5000 }]]);
    await sleep(20);
    socket.disconnect();
    const r = await poll;
    assert.deepEqual(r.msgs.slice(1), [[T.CLOSE, 0, 'server namespace disconnect']]);
  });

  test('a failed resume does not process the batch (its seqs belong to the lost session)', async () => {
    await setup();
    const got = [];
    env.io.on('connection', (s) => s.on('e', (x) => got.push(x)));
    const r = await post([[T.HELLO, { ...ids(), ack: 3 }], [T.EVENT, 4, 'e', 'stale']]);
    assert.equal(r.msgs[0][1].resumed, false);
    assert.equal(r.msgs[0][1].reason, 'unknown');
    assert.equal(r.msgs[0][1].ack, 0);
    await sleep(20);
    assert.deepEqual(got, []);
  });

  test('a closing batch never creates a session: 204 for a session that is gone', async () => {
    await setup();
    let connections = 0;
    let middlewares = 0;
    env.io.use((socket, next) => { middlewares++; next(); });
    env.io.on('connection', () => connections++);
    // unknown session (e.g. expired while the tab was in the background, then the tab is closed)
    const res = await fetch(env.httpUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain;charset=UTF-8' },
      body: JSON.stringify([[T.HELLO, { ...ids(), ack: 0 }], [T.CLOSE, 0, '']]),
    });
    assert.equal(res.status, 204);
    assert.equal(await res.text(), '');
    // CLOSE over the WebSocket first, then the same session's beacon: no second session
    const ws = await RawClient.connect(env.url);
    const { sid, token } = ids();
    await ws.hello({ sid, token, create: true, ack: 0 });
    ws.send([T.CLOSE, 0, '']);
    await ws.closed;
    const beacon = await post([[T.HELLO, { sid, token, ack: 0 }], [T.CLOSE, 0, '']]);
    assert.equal(beacon.status, 204);
    await sleep(20);
    assert.equal(connections, 1);
    assert.equal(middlewares, 1);
    assert.equal(env.io.sockets.sockets.size, 0);
  });

  test('middleware refusal answers ERROR', async () => {
    await setup();
    env.io.use((s, next) => next(Object.assign(new Error('nope'), { data: 1 })));
    const r = await post([[T.HELLO, { ...ids(), create: true, ack: 0 }]]);
    assert.deepEqual(r.msgs, [[T.ERROR, { message: 'nope', data: 1 }]]);
  });

  test('HTTP-only session: suspend when polls stop, expiry later', async () => {
    await setup({ pingInterval: 40, pingTimeout: 40, sessionTimeout: 100 });
    const conn = nextConnection();
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const socket = await conn;
    const events = [];
    socket.on('suspend', () => events.push('suspend'));
    socket.on('resume', () => events.push('resume'));
    const ended = new Promise((r) => socket.on('disconnect', r));
    await sleep(120);
    assert.deepEqual(events, ['suspend']);
    await post([[T.HELLO, { sid, token, ack: 0 }]]);
    assert.deepEqual(events, ['suspend', 'resume']);
    assert.equal(await ended, 'session timeout');
  });

  test('rejects bad requests', async () => {
    await setup({ maxPayload: 2000 });
    const base = `http://127.0.0.1:${env.port}${env.io.opts.path}`;
    assert.equal((await fetch(env.httpUrl)).status, 405);
    assert.equal((await post([[T.HELLO, {}]], { url: base })).status, 400);
    assert.equal((await post([], { raw: 'not json' })).status, 400);
    assert.equal((await post([[T.EVENT, 1, 'x']])).status, 400);
    assert.equal((await post([[T.HELLO, {}], [T.PING, 0]])).status, 400);
    // the body may exceed maxPayload by 64 KiB (HELLO, framing), each message may not
    assert.equal((await post([[T.HELLO, {}], [T.EVENT, 1, 'x', 'y'.repeat(1900)],
      [T.EVENT, 2, 'x', 'y'.repeat(1900)]])).status, 200);
    assert.equal((await post([[T.HELLO, {}], [T.EVENT, 1, 'x', 'y'.repeat(2000 + 65536)]])).status, 413);
  });

  test('other request listeners still get their requests; CORS preflight', async () => {
    const { createServer } = await import('node:http');
    const { Server } = await import('../src/server/index.js');
    const http = createServer((req, res) => res.end('app'));
    const io = new Server(http, { cors: { origin: 'https://example.com', credentials: true } });
    await new Promise((r) => http.listen(0, '127.0.0.1', r));
    env = { close: () => new Promise((r) => io.close(() => r())) };
    const port = http.address().port;
    assert.equal(await (await fetch(`http://127.0.0.1:${port}/other`)).text(), 'app');
    const pre = await fetch(`http://127.0.0.1:${port}/dxsocket?v=1`, {
      method: 'OPTIONS',
      headers: { Origin: 'https://example.com', 'Access-Control-Request-Method': 'POST' },
    });
    assert.equal(pre.status, 204);
    assert.equal(pre.headers.get('access-control-allow-origin'), 'https://example.com');
    assert.equal(pre.headers.get('access-control-allow-credentials'), 'true');
    const denied = await fetch(`http://127.0.0.1:${port}/dxsocket?v=1`, {
      method: 'OPTIONS', headers: { Origin: 'https://evil.example' },
    });
    assert.equal(denied.headers.get('access-control-allow-origin'), null);
  });
});

describe('concurrent creation of one session', () => {
  test('several requests waiting for a creation that fails create one session', async () => {
    await setup({ sessionTimeout: 100, pingInterval: 50, pingTimeout: 50 });
    let calls = 0;
    env.io.use((socket, next) => {
      const err = calls++ === 0 ? new Error('temporary') : undefined;
      setTimeout(() => next(err), 30);
    });
    let connections = 0;
    env.io.on('connection', () => connections++);
    const { sid, token } = ids();
    const results = await Promise.all(Array.from({ length: 4 }, () =>
      post([[T.HELLO, { sid, token, create: true }]])));
    assert.equal(results.filter((r) => r.msgs[0][0] === T.ERROR).length, 1);
    assert.equal(results.filter((r) => r.msgs[0][1].resumed === false).length, 1);
    assert.equal(connections, 1);
    assert.equal(env.io.sockets.sockets.size, 1);
    await sleep(500);
    assert.equal(env.io.sockets.sockets.size, 0); // nothing is left after the expiry
  });
});

describe('failed resume', () => {
  test('is answered at once, with the messages of the new session from seq 1', async () => {
    await setup();
    env.io.on('connection', (socket) => socket.emit('hi', 1));
    env.io.handle('r', () => assert.fail('must not be processed'));
    for (const batch of [[], [[T.REQUEST, 9, 'r']]]) {
      const t0 = Date.now();
      const r = await post([[T.HELLO, { ...ids(), ack: 5, wait: 5000 }], ...batch]);
      assert.ok(Date.now() - t0 < 1000);
      assert.equal(r.msgs[0][1].resumed, false);
      assert.equal(r.msgs[0][1].reason, 'unknown');
      assert.deepEqual(r.msgs.slice(1), [[T.EVENT, 1, 'hi', 1]]);
    }
  });
});

describe('messages held for a gap', () => {
  test('are limited in bytes, the rest is dropped and can be sent again', async () => {
    await setup({ maxPayload: 1000 });
    const got = [];
    env.io.on('connection', (s) => s.on('e', (n) => got.push(n)));
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const send = async (...seqs) => {
      const r = await post([[T.HELLO, { sid, token, ack: 0 }],
        ...seqs.map((n) => [T.EVENT, n, 'e', n, 'x'.repeat(60000 / seqs.length)])]);
      return r.msgs[0][1].ack;
    };
    for (let round = 0; round < 2; round++) { // twice: the space is given back
      const first = round * 6 + 1;
      for (let n = first + 1; n < first + 6; n++) assert.equal(await send(n), first - 1);
      assert.equal(await send(first + 1), first - 1); // a duplicate takes no space
      assert.equal(await send(first), first + 3); // three bodies were held
      assert.equal(await send(first + 4, first + 5), first + 5);
    }
    assert.deepEqual(got, Array.from({ length: 12 }, (_, i) => i + 1));
  });
});

describe('messages dropped beyond the window', () => {
  test('the response does not wait for requests that were dropped', async () => {
    await setup({ maxPayload: 1000 });
    env.io.handle('r', (socket, n) => n);
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const send = (n) => post([[T.HELLO, { sid, token, ack: 0, wait: 5000 }], [T.REQUEST, n, 'r', n, 'x'.repeat(60000)]]);
    const held = [2, 3, 4].map(send);
    await sleep(100);
    const t0 = Date.now();
    const r = await send(5);
    assert.ok(Date.now() - t0 < 1000);
    assert.equal(r.msgs[0][1].ack, 0);
    await send(1);
    await Promise.all(held);
    assert.equal((await send(5)).msgs[0][1].ack, 5);
  });
});

describe('batches with several requests', () => {
  test('a slow request does not delay the answers of the others', async () => {
    await setup();
    env.io.handle('fast', () => 'f');
    let release;
    env.io.handle('slow', () => new Promise((r) => (release = () => r('s'))));
    const { sid, token } = ids();
    const t0 = Date.now();
    const a = await post([
      [T.HELLO, { sid, token, create: true, ack: 0, wait: 5000 }],
      [T.REQUEST, 1, 'slow'], [T.REQUEST, 2, 'fast'], [T.REQUEST, 3, 'fast'],
    ]);
    assert.ok(Date.now() - t0 < 1000);
    assert.equal(a.msgs[0][1].ack, 3);
    assert.deepEqual(a.msgs.slice(1), [[T.REPLY, 1, 2, 'f'], [T.REPLY, 2, 3, 'f']]);
    const poll = post([[T.HELLO, { sid, token, ack: 2, wait: 5000 }]]);
    await sleep(20);
    release();
    assert.deepEqual((await poll).msgs.slice(1), [[T.REPLY, 3, 1, 's']]);
  });
});

describe('a long poll next to a batch', () => {
  /** A session with a held poll and a batch whose request waits for `release()`. */
  async function start(signal) {
    await setup();
    let release;
    env.io.handle('r', () => new Promise((r) => (release = () => r('done'))));
    const { sid, token } = ids();
    await post([[T.HELLO, { sid, token, create: true, ack: 0 }]]);
    const poll = post([[T.HELLO, { sid, token, ack: 0, wait: 5000 }]]).then((r) => ({ ...r, at: Date.now() }));
    await sleep(30);
    const batch = fetch(env.httpUrl, {
      method: 'POST', signal, body: JSON.stringify([[T.HELLO, { sid, token, ack: 0, wait: 5000 }], [T.REQUEST, 1, 'r']]),
    }).then((r) => r.json());
    batch.catch(() => {});
    while (!release) await sleep(5);
    return { sid, token, poll, batch, release, socket: [...env.io.sockets.sockets.values()][0] };
  }
  const reply = [T.REPLY, 1, 1, 'done'];

  test('leaves the answer to the batch, and sends it too if no ack arrives', async () => {
    const { poll, batch, release } = await start();
    const t0 = Date.now();
    release();
    assert.deepEqual((await batch).slice(1), [reply]);
    assert.ok(Date.now() - t0 < 300);
    const r = await poll;
    assert.deepEqual(r.msgs.slice(1), [reply]);
    assert.ok(r.at - t0 >= 900 && r.at - t0 < 2000, `${r.at - t0} ms`);
  });

  test('goes on after the ack, and answers a newer message at once', async () => {
    const { sid, token, poll, batch, release, socket } = await start();
    release();
    await batch;
    await post([[T.HELLO, { sid, token, ack: 1 }]]);
    await sleep(1200);
    const t0 = Date.now();
    socket.emit('new');
    const r = await poll;
    assert.deepEqual(r.msgs.slice(1), [[T.EVENT, 2, 'new']]);
    assert.ok(r.at - t0 < 300);
  });

  test('answers a newer message at once without an ack', async () => {
    const { poll, batch, release, socket } = await start();
    release();
    await batch;
    const t0 = Date.now();
    socket.emit('new');
    const r = await poll;
    assert.deepEqual(r.msgs.slice(1), [reply, [T.EVENT, 2, 'new']]);
    assert.ok(r.at - t0 < 300);
  });

  test('answers at once when the client of the batch is gone', async () => {
    const ctrl = new AbortController();
    const { poll, release } = await start(ctrl.signal);
    ctrl.abort();
    await sleep(50);
    const t0 = Date.now();
    release();
    const r = await poll;
    assert.deepEqual(r.msgs.slice(1), [reply]);
    assert.ok(r.at - t0 < 300, `${r.at - t0} ms`);
  });
});

describe('temporary refusal', () => {
  test('ERROR carries retryAfter', async () => {
    await setup();
    let err;
    env.io.use((s, next) => next(err));
    const cases = [[250, 250], [0, 0], [-1, undefined], ['5', undefined], [Infinity, undefined], [undefined, undefined]];
    for (const [value, sent] of cases) {
      err = Object.assign(new Error('busy'), { retryAfter: value });
      const r = await post([[T.HELLO, { ...ids(), create: true, ack: 0 }]]);
      assert.deepEqual(r.msgs, [[T.ERROR, { message: 'busy', ...(sent === undefined ? {} : { retryAfter: sent }) }]]);
    }
  });
});
