// Client over the HTTP transport: fast start before the WebSocket, long-poll fallback.

import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { io, SessionLostError } from '../src/client/index.js';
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
    await waitFor(() => s.bufferedCount === 0); // the response with the ack comes a bit later
  });
});

describe('session loss over HTTP', { timeout: 10000 }, () => {
  /** Ends every session the way expiry does: the client is not told. */
  const expireAll = () => {
    for (const s of [...env.io.sockets.sockets.values()]) s._session.terminate(null, 'session timeout', 'expired');
  };
  const record = (s) => {
    const log = [];
    s.on('connect', () => log.push(`connect ${s.recovered} ${s.lostReason}`));
    s.on('disconnect', (reason) => log.push(`disconnect ${reason}`));
    return log;
  };

  test('long polling goes on in the new session and the loss is reported', async () => {
    env = await startServer({ ackDelay: 10 });
    env.io.on('connection', (socket) => socket.emit('hi'));
    const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1 });
    const log = record(s);
    const got = [];
    s.on('hi', () => log.push('hi'));
    s.on('push', (x) => got.push(x));
    await waitFor(() => log.includes('hi'));
    const id = s.id;
    await sleep(50);
    log.length = 0;
    expireAll();
    // the application emits nothing: only the long poll can find out
    await waitFor(() => log.includes('hi'));
    assert.deepEqual(log, ['disconnect session lost', 'connect false expired', 'hi']);
    assert.notEqual(s.id, id);
    for (let i = 0; i < 3; i++) {
      env.io.emit('push', i);
      await waitFor(() => got.length === i + 1);
    }
    assert.deepEqual(got, [0, 1, 2]);
    assert.equal(env.io.sockets.sockets.size, 1);
  });

  test('long polling reconnects after a CLOSE from the server, with backoff', async () => {
    env = await startServer({ ackDelay: 10 });
    let connections = 0;
    env.io.on('connection', () => connections++);
    const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1, reconnectionDelay: 200, reconnectionDelayMax: 200 });
    const log = record(s);
    await waitFor(() => s.connected);
    await sleep(50);
    log.length = 0;
    for (const x of env.io.sockets.sockets.values()) x._session.terminate(3, 'policy');
    const t0 = Date.now();
    await waitFor(() => s.connected && log.length === 2);
    assert.ok(Date.now() - t0 >= 80, 'not at once');
    assert.deepEqual(log, ['disconnect policy', 'connect false policy']);
    assert.equal(connections, 2);
    const pushed = new Promise((r) => s.once('push', r));
    env.io.emit('push', 1);
    assert.equal(await pushed, 1);
  });

  test('disconnect() in the disconnect or connect handler stops everything', async () => {
    for (const event of ['disconnect', 'connect']) {
      env = await startServer({ ackDelay: 10 });
      env.io.on('connection', (socket) => socket.emit('hi'));
      const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1 });
      await waitFor(() => s.connected);
      await sleep(50);
      let after = 0;
      s.once(event, () => {
        s.on('hi', () => after++);
        s.disconnect();
      });
      expireAll();
      await waitFor(() => !s.active);
      await sleep(100);
      assert.equal(s.connected, false);
      assert.equal(after, 0);
      assert.equal(env.io.sockets.sockets.size, 0);
      await env.close();
      env = null;
    }
  });

  test('auth is sent again, so the new session passes the middleware', async () => {
    env = await startServer({ ackDelay: 10 });
    env.io.use((socket, next) => next(socket.handshake.auth.token === 'ok' ? undefined : new Error('not authorized')));
    env.io.handle('echo', (socket, x) => x);
    const auth = async () => {
      await sleep(5);
      return { token: 'ok' };
    };
    const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1, auth });
    const log = record(s);
    const errors = [];
    s.on('connect_error', (e) => errors.push(e.message));
    await waitFor(() => s.connected);
    await sleep(50);
    log.length = 0;
    expireAll();
    await waitFor(() => log.length === 2);
    assert.deepEqual(log, ['disconnect session lost', 'connect false expired']);
    assert.equal(await s.request('echo', 7), 7);
    assert.equal(s.active, true);
    assert.ok(!errors.includes('not authorized'));
  });

  test('a session replaced while auth is being resolved: the message is sent once in the new one', async () => {
    env = await startServer({ ackDelay: 10 });
    const got = [];
    env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
    let release;
    let slow = false;
    let calls = 0;
    // the call for the HTTP batch hangs, the one for the WebSocket does not
    const auth = () => {
      if (!slow || calls++ > 0) return {};
      return new Promise((r) => (release = () => r({})));
    };
    let blockUntil = null;
    const dropped = [];
    const s = client({
      auth,
      onDrop: (lost) => dropped.push(...lost),
      WebSocket: class {
        constructor(url, protocol) {
          return new (slowWebSocket(blockUntil ?? 0))(url, protocol);
        }
      },
    });
    await waitFor(() => s.connected);
    let openWs;
    blockUntil = new Promise((r) => (openWs = r));
    slow = true;
    for (const x of [...env.io.sockets.sockets.values()]) {
      const { ws } = x._session;
      x._session.terminate(null, 'session timeout', 'expired');
      ws.terminate();
    }
    await waitFor(() => !s.connected);
    s.emit('n', 1);
    await waitFor(() => release);
    openWs();
    await waitFor(() => s.connected);
    release();
    await waitFor(() => got.length === 1);
    await sleep(100);
    assert.deepEqual(got, [1]);
    assert.deepEqual(dropped, []);
    assert.equal(s.recovered, false);
  });
});

describe('answers without a WebSocket', { timeout: 10000 }, () => {
  /** A WebSocket stuck in the handshake: neither opens nor fails. */
  const Stuck = slowWebSocket(new Promise(() => {}));

  test('a slow request does not delay the others, and its answer comes as soon as it is ready', async () => {
    env = await startServer({ ackDelay: 10 });
    let calls = 0;
    env.io.handle('fast', (socket, x) => x);
    env.io.handle('slow', async () => { calls++; await sleep(600); return 'slow'; });
    const s = client({ WebSocket: Stuck, httpWait: 200 }); // the answer takes several polls
    const t0 = Date.now();
    const slow = s.request('slow').then((r) => [r, Date.now() - t0]);
    assert.equal(await s.request('fast', 1), 1);
    assert.ok(Date.now() - t0 < 400);
    const [r, ms] = await slow;
    assert.equal(r, 'slow');
    assert.ok(ms < 1500, `took ${ms} ms`);
    assert.equal(calls, 1);
  });

  test('a WebSocket stuck in the handshake: long polling after pollTimeout', async () => {
    env = await startServer({ ackDelay: 10 });
    const s = client({ WebSocket: Stuck, pollTimeout: 100 });
    const t0 = Date.now();
    await new Promise((r) => s.once('connect', r));
    assert.ok(Date.now() - t0 >= 90);
    assert.equal(s.transport, 'http');
    const pushed = new Promise((r) => s.once('push', r));
    env.io.emit('push', 1);
    assert.equal(await pushed, 1);
  });

  test('the answer of an accepted request is fetched over HTTP when the WebSocket is lost', async () => {
    env = await startServer({ ackDelay: 10 });
    let release;
    let calls = 0;
    env.io.handle('slow', () => { calls++; return new Promise((r) => (release = () => r('done'))); });
    let stuck = false;
    const s = client({
      WebSocket: class { constructor(url, p) { return new (stuck ? Stuck : slowWebSocket(0))(url, p); } },
    });
    await waitFor(() => s.connected);
    const r = s.request('slow');
    await waitFor(() => release && s.bufferedCount === 0); // accepted and acknowledged
    stuck = true;
    for (const x of env.io.sockets.sockets.values()) x._session.ws.terminate();
    await waitFor(() => !s.connected);
    release();
    assert.equal(await r, 'done');
    assert.equal(s.connected, false); // the WebSocket is still not there
    assert.equal(calls, 1);
  });

  test('the poll ends when the WebSocket opens, and that is not a failure', async () => {
    env = await startServer({ ackDelay: 10 });
    let release;
    env.io.handle('slow', () => new Promise((r) => (release = () => r('done'))));
    let requests = 0;
    let inFlight = 0;
    env.http.prependListener('request', (req, res) => {
      requests++;
      inFlight++;
      res.on('close', () => inFlight--);
    });
    let open;
    const s = client({ WebSocket: slowWebSocket(new Promise((r) => (open = r))), pollTimeout: 50 });
    const log = [];
    for (const e of ['connect', 'disconnect', 'connect_error']) s.on(e, (x) => log.push(`${e} ${x?.message ?? x ?? s.transport}`));
    const r = s.request('slow');
    // the batch with the request, and the long poll that follows the one that brought `connect`
    await waitFor(() => s.connected && release && inFlight === 2 && requests >= 3);
    const before = requests;
    open();
    await waitFor(() => s.transport === 'websocket' && inFlight === 1);
    release();
    assert.equal(await r, 'done');
    await sleep(600); // longer than the delay after a failure
    assert.equal(requests, before);
    assert.deepEqual(log, ['connect http']);
  });
});

describe('temporary refusal', { timeout: 10000 }, () => {
  for (const [name, opts] of [['WebSocket', {}], ['WebSocket only', { http: false }], ['HTTP', { WebSocket: BlockedWebSocket, pollAfter: 1 }]]) {
    test(`${name}: the client keeps trying and nothing is lost or repeated`, async () => {
      env = await startServer({ ackDelay: 10 });
      let down = true;
      let tries = 0;
      env.io.use((socket, next) => {
        tries++;
        next(down ? Object.assign(new Error('db is down'), { retryAfter: 100, data: { a: 1 } }) : undefined);
      });
      const got = [];
      env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
      env.io.handle('echo', (socket, x) => x);
      const dropped = [];
      const s = client({ ...opts, onDrop: (l) => dropped.push(...l) });
      const errors = [];
      s.on('connect_error', (e) => errors.push([e.message, e.retryAfter, e.data, s.active]));
      s.emit('n', 1);
      const r = s.request('echo', 'x');
      const t0 = Date.now();
      const refused = () => errors.find((e) => e[0] === 'db is down');
      await waitFor(() => tries >= 3 && refused());
      // both transports try, neither of them more often than every retryAfter
      assert.ok(tries <= 2 * ((Date.now() - t0) / 100 + 1) + 1, `${tries} tries`);
      assert.equal(s.active, true);
      assert.equal(s.connected, false);
      assert.deepEqual(refused(), ['db is down', 100, { a: 1 }, true]);
      s.emit('n', 2);
      down = false;
      await waitFor(() => s.connected);
      assert.equal(await r, 'x');
      await waitFor(() => got.length === 2);
      await sleep(50);
      assert.deepEqual(got, [1, 2]);
      assert.deepEqual(dropped, []);
      assert.equal(env.io.sockets.sockets.size, 1);
    });
  }

  test('while creating a new session after a loss', async () => {
    env = await startServer({ ackDelay: 10 });
    let down = false;
    env.io.use((socket, next) => next(down ? Object.assign(new Error('busy'), { retryAfter: 0 }) : undefined));
    const got = [];
    env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
    const s = client();
    await waitFor(() => s.connected);
    down = true;
    for (const x of [...env.io.sockets.sockets.values()]) {
      const { ws } = x._session;
      x._session.terminate(null, 'session timeout', 'expired');
      ws.terminate();
    }
    await waitFor(() => !s.connected);
    s.emit('n', 1); // only ever refused, so not transmitted
    await sleep(150);
    assert.equal(s.active, true);
    down = false;
    await waitFor(() => s.connected && got.length === 1);
    assert.equal(s.recovered, false);
    assert.equal(s.lostReason, 'expired');
    await sleep(50);
    assert.deepEqual(got, [1]);
  });
});

describe('refusals, polls and giving up', { timeout: 30000 }, () => {
  const Stuck = slowWebSocket(new Promise(() => {}));
  const busy = (retryAfter) => Object.assign(new Error('busy'), { retryAfter });
  const realFetch = globalThis.fetch;
  afterEach(() => { globalThis.fetch = realFetch; });

  /** A real WebSocket whose HELLO is delayed, or a stuck one while `net.stuck`. */
  const switchable = (net, helloDelay = 0) => class {
    constructor(url, protocol) {
      if (net.stuck) return new Stuck(url, protocol);
      const ws = new WebSocket(url, protocol);
      const send = ws.send.bind(ws);
      let first = helloDelay > 0;
      ws.send = (d) => {
        if (!first) return send(d);
        first = false;
        setTimeout(() => send(d), helloDelay);
      };
      return ws;
    }
  };
  const serverSockets = () => [...env.io.sockets.sockets.values()];
  const cut = () => { for (const x of serverSockets()) x._session.ws?.terminate(); };
  const expire = () => {
    for (const x of serverSockets()) {
      const { ws } = x._session;
      x._session.terminate(null, 'session timeout', 'expired');
      ws?.terminate();
    }
  };

  test('a late refusal over HTTP does not make a message sent over the WebSocket "not transmitted"', async () => {
    env = await startServer({ ackDelay: 100000 }); // nothing is acknowledged
    let hellos = 0;
    env.io.use((socket, next) => next(hellos++ === 0 ? busy(6000) : undefined));
    let runs = 0;
    env.io.handle('pay', () => { runs++; return new Promise(() => {}); });
    let responses = 0;
    globalThis.fetch = async (...a) => { // the response is slower than the WebSocket
      const res = await realFetch(...a);
      await sleep(200);
      responses++;
      return res;
    };
    const s = client({ WebSocket: switchable({}, 60) });
    const lost = assert.rejects(s.request('pay'), SessionLostError);
    await waitFor(() => s.connected && runs === 1 && responses === 1);
    await sleep(20);
    assert.equal(s.bufferedCount, 1);
    expire();
    await lost;
    await waitFor(() => s.connected && !s.recovered);
    await sleep(100);
    assert.equal(runs, 1);
  });

  for (const late of [false, true]) {
    test(`retryAfter over HTTP ends when the WebSocket connects (${late ? 'late' : 'early'} refusal)`, async () => {
      env = await startServer({ ackDelay: 10 });
      let hellos = 0;
      env.io.use((socket, next) => next(hellos++ === 0 ? busy(60000) : undefined));
      env.io.handle('q', () => 1);
      let responses = 0;
      globalThis.fetch = async (...a) => {
        const res = await realFetch(...a);
        if (late) await sleep(150);
        responses++;
        return res;
      };
      const net = {};
      const s = client({ WebSocket: switchable(net, 60) });
      s.emit('x');
      await waitFor(() => s.connected && responses === 1);
      await sleep(20);
      net.stuck = true;
      cut();
      await waitFor(() => !s.connected);
      const t0 = Date.now();
      assert.equal(await s.timeout(3000).request('q'), 1);
      assert.ok(Date.now() - t0 < 1000);
    });
  }

  test('long polling: a session lost to a temporary refusal is reported at once', async () => {
    env = await startServer({ ackDelay: 10 });
    let down = false;
    env.io.use((socket, next) => next(down ? busy(700) : undefined));
    const s = client({ WebSocket: Stuck, pollTimeout: 20 });
    await waitFor(() => s.connected);
    const log = [];
    for (const e of ['connect', 'disconnect', 'connect_error']) s.on(e, (x) => log.push(`${e} ${x?.message ?? x ?? s.recovered}`));
    down = true;
    expire();
    await waitFor(() => log.length === 2, 500);
    assert.deepEqual(log, ['disconnect session lost', 'connect_error busy']);
    assert.equal(s.connected, false);
    assert.equal(s.transport, null);
    assert.equal(s.active, true);
    down = false;
    await waitFor(() => s.connected);
    assert.deepEqual(log.slice(2), ['connect false']);
    assert.equal(s.lostReason, 'expired');
  });

  test('reconnection: false: gives up when neither transport works', async () => {
    globalThis.fetch = async () => { throw new TypeError('fetch failed'); };
    env = await startServer();
    const s = client({ WebSocket: Stuck, reconnection: false, pollTimeout: 30, timeout: 150 });
    await sleep(100);
    assert.equal(s.active, true); // the WebSocket is still being tried
    await waitFor(() => !s.active);
    // connect() starts over
    globalThis.fetch = realFetch;
    s.connect();
    await waitFor(() => s.connected);
    assert.equal(s.transport, 'http');
  });

  test('reconnection: false: stays connected while long polling works, gives up when it is lost', async () => {
    env = await startServer({ ackDelay: 10 });
    const s = client({ WebSocket: Stuck, reconnection: false, pollTimeout: 30, timeout: 150 });
    await waitFor(() => s.connected);
    await sleep(300); // the WebSocket has timed out
    assert.equal(s.connected, true);
    assert.equal(s.active, true);
    let reason;
    s.on('disconnect', (r) => (reason = r));
    globalThis.fetch = async () => { throw new TypeError('fetch failed'); };
    env.io.emit('wake'); // ends the poll in flight
    await waitFor(() => !s.active);
    assert.equal(s.connected, false);
    assert.equal(reason, 'transport error');
  });

  describe('giving up is reported once, with active === false', () => {
    const down = async () => { await sleep(30); throw new TypeError('fetch failed'); };
    const record = (s) => {
      const log = [];
      for (const e of ['disconnect', 'connect_error']) s.on(e, (x) => log.push([e, x.message ?? x, s.active]));
      return log;
    };
    const ends = (log) => log.filter((x) => !x[2]);

    test('WebSocket only', async () => {
      env = await startServer();
      const s = client({ WebSocket: BlockedWebSocket, http: false, reconnectionAttempts: 2 });
      const log = record(s);
      await waitFor(() => !s.active);
      await sleep(50);
      assert.deepEqual(log.map((x) => x[2]), [true, true, false]);
    });

    test('long polling fails last', async () => {
      env = await startServer();
      globalThis.fetch = down;
      const s = client({ WebSocket: BlockedWebSocket, pollAfter: 1, reconnectionAttempts: 1, reconnectionDelay: 1 });
      const log = record(s);
      await waitFor(() => !s.active);
      await sleep(50);
      assert.deepEqual(ends(log), [['connect_error', 'connection failed: fetch failed', false]]);
      assert.equal(log.at(-1)[2], false);
    });

    test('a connection by long polling is lost', async () => {
      env = await startServer({ ackDelay: 10 });
      const s = client({ WebSocket: Stuck, reconnection: false, pollTimeout: 20, timeout: 100 });
      await waitFor(() => s.connected);
      await sleep(150);
      const log = record(s);
      globalThis.fetch = down;
      env.io.emit('wake');
      await waitFor(() => !s.active);
      await sleep(50);
      assert.deepEqual(log, [['disconnect', 'transport error', false]]);
    });

    test('the WebSocket is lost; connect() in the handler starts over', async () => {
      env = await startServer({ ackDelay: 10 });
      const s = client({ http: false, reconnection: false });
      await waitFor(() => s.connected);
      const log = record(s);
      s.once('disconnect', () => s.connect());
      cut();
      await waitFor(() => log.length === 1 && s.connected);
      assert.deepEqual(log, [['disconnect', 'transport close', false]]);
      assert.equal(s.recovered, true);
    });

    test('a temporary refusal without attempts left', async () => {
      env = await startServer();
      env.io.use((socket, next) => next(busy(10)));
      for (const opts of [{ http: false }, { WebSocket: Stuck, pollTimeout: 20, timeout: 60 }]) {
        const s = client({ reconnection: false, ...opts });
        const log = record(s);
        await waitFor(() => !s.active);
        await sleep(100);
        assert.equal(ends(log).length, 1, JSON.stringify(log));
        assert.equal(log.at(-1)[2], false);
      }
    });
  });

  test('reconnectionAttempts are available again after the loss of long polling', async () => {
    env = await startServer({ ackDelay: 10 });
    let opened = 0;
    class Blocked extends BlockedWebSocket { constructor(...a) { super(...a); opened++; } }
    const s = client({ WebSocket: Blocked, pollAfter: 1, reconnectionAttempts: 2 });
    await waitFor(() => s.connected && opened === 3);
    await sleep(60);
    assert.equal(opened, 3);
    globalThis.fetch = async () => { throw new TypeError('fetch failed'); };
    env.io.emit('wake');
    await waitFor(() => !s.active); // both transports are down
    assert.equal(s.connected, false);
    assert.equal(opened, 5);
  });

  test('httpWait: 0 does not make the client poll without a pause', async () => {
    env = await startServer({ ackDelay: 10 });
    env.io.handle('slow', async () => { await sleep(300); return 1; });
    let requests = 0;
    env.http.prependListener('request', () => requests++);
    const s = client({ WebSocket: Stuck, httpWait: 0 });
    assert.equal(await s.request('slow'), 1);
    assert.ok(requests <= 3, `${requests} requests`);
  });

  test('a poll for an answer does not take the place of a batch', async () => {
    env = await startServer({ ackDelay: 10 });
    env.io.handle('slow', () => new Promise(() => {}));
    env.io.handle('fast', () => 1);
    const net = {};
    const s = client({ WebSocket: switchable(net), httpWait: 3000 });
    const slow = () => s.request('slow').catch(() => {});
    await waitFor(() => s.connected);
    slow();
    await waitFor(() => s.bufferedCount === 0);
    net.stuck = true;
    cut();
    await waitFor(() => !s.connected);
    await sleep(30); // the poll is in flight
    for (let i = 0; i < 3; i++) {
      slow();
      await sleep(20);
    }
    const t0 = Date.now();
    assert.equal(await s.request('fast'), 1);
    assert.ok(Date.now() - t0 < 1000, `took ${Date.now() - t0} ms`);
  });

  test('retryAfter of one batch ends when another one is accepted', async () => {
    env = await startServer({ ackDelay: 10 });
    let hellos = 0;
    env.io.use(async (socket, next) => {
      const first = hellos++ === 0;
      await sleep(50); // both batches are on the server
      next(first ? busy(60000) : undefined);
    });
    const got = [];
    env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
    const s = client({ WebSocket: Stuck, pollTimeout: 200 });
    s.emit('n', 1);
    await sleep(10);
    s.emit('n', 2);
    await waitFor(() => s.connected && got.length === 2, 1500);
    assert.deepEqual(got, [1, 2]);
    assert.equal(hellos, 2);
  });

  test('a late final refusal over HTTP does not end the session opened over the WebSocket', async () => {
    env = await startServer({ ackDelay: 10 });
    let hellos = 0;
    env.io.use((socket, next) => next(hellos++ === 0 ? new Error('no') : undefined));
    const got = [];
    env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
    let responses = 0;
    globalThis.fetch = async (...a) => {
      const res = await realFetch(...a);
      await sleep(200);
      responses++;
      return res;
    };
    const s = client({ WebSocket: switchable({}, 60) });
    const log = [];
    for (const e of ['connect', 'disconnect', 'connect_error']) s.on(e, () => log.push(e));
    s.emit('n', 1);
    await waitFor(() => s.connected && responses === 1);
    await sleep(50);
    s.emit('n', 2);
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, [1, 2]);
    assert.deepEqual(log, ['connect']);
    assert.equal(s.transport, 'websocket');
    assert.equal(hellos, 2);
  });

  test('retryAfter replaces a shorter delay that is already running', async () => {
    env = await startServer();
    const at = [];
    let refusedAt = 0;
    globalThis.fetch = async () => {
      at.push(Date.now());
      const n = at.length;
      await sleep(n === 1 ? 20 : 60);
      if (n === 1) return new Response('', { status: 500 });
      refusedAt ||= Date.now();
      return new Response('[[10,{"message":"busy","retryAfter":800}]]');
    };
    const s = client({ WebSocket: Stuck, pollTimeout: Infinity });
    s.emit('a');
    await sleep(5);
    s.emit('b');
    await waitFor(() => at.length === 3);
    assert.ok(at[2] - refusedAt >= 790, `tried again after ${at[2] - refusedAt} ms`);
  });

  for (const [name, opts] of [
    ['WebSocket', { http: false, reconnectionDelay: 200, reconnectionDelayMax: 200 }],
    ['HTTP', { WebSocket: Stuck, pollTimeout: Infinity }],
  ]) {
    test(`clients refused together do not come back together: ${name}`, async () => {
      env = await startServer();
      const N = 25;
      const tries = Array.from({ length: N }, () => []);
      env.io.use((socket, next) => {
        const l = tries[socket.handshake.auth.n];
        l.push(Date.now());
        next(l.length === 1 ? busy(600) : undefined); // longer than the backoff
      });
      for (let n = 0; n < N; n++) client({ ...opts, auth: { n } }).emit('x');
      await waitFor(() => tries.every((l) => l.length === 2));
      const delays = tries.map(([a, b]) => b - a).sort((a, b) => a - b);
      assert.ok(delays[0] >= 595, `${delays[0]} ms`);
      assert.ok(delays[N - 1] - delays[0] > 50, `all within ${delays[N - 1] - delays[0]} ms`);
    });
  }

  for (const mode of ['a poll waits for a slow answer', 'long polling']) {
    test(`the last answer before a pause is not downloaded by a poll too: ${mode}`, async () => {
      env = await startServer({ ackDelay: 10 });
      const big = 'x'.repeat(20000);
      env.io.handle('fast', async () => { await sleep(3); return big; });
      let release;
      env.io.handle('slow', () => new Promise((r) => (release = r)));
      let bytes = 0;
      let requests = 0;
      globalThis.fetch = async (...a) => {
        requests++;
        const res = await realFetch(...a);
        bytes += Number(res.headers.get('content-length'));
        return res;
      };
      const s = client({ WebSocket: Stuck, pollTimeout: mode === 'long polling' ? 20 : Infinity });
      if (mode === 'long polling') await waitFor(() => s.connected);
      const slow = s.request('slow');
      await s.request('fast');
      await sleep(400); // the poll is held, everything is acknowledged
      bytes = requests = 0;
      assert.equal(await s.request('fast'), big);
      await sleep(1500);
      assert.ok(bytes < big.length * 1.2, `${bytes} bytes for ${big.length}`);
      assert.equal(requests, 2); // the request and the ack; the poll is still held
      assert.equal(serverSockets()[0]._session.bufferedCount, 0);
      const t0 = Date.now();
      release('s');
      assert.equal(await slow, 's');
      assert.ok(Date.now() - t0 < 300, `took ${Date.now() - t0} ms`);
    });
  }

  for (const mode of ['a poll waits for a slow answer', 'long polling']) {
    test(`answers are not downloaded by a poll too: ${mode}`, async () => {
      env = await startServer({ ackDelay: 10 });
      const big = 'x'.repeat(20000);
      env.io.handle('fast', async () => { await sleep(3); return big; });
      env.io.handle('sync', () => big);
      let release;
      env.io.handle('slow', () => new Promise((r) => (release = r)));
      let bytes = 0;
      let requests = 0;
      globalThis.fetch = async (...a) => {
        requests++;
        const res = await realFetch(...a);
        bytes += Number(res.headers.get('content-length'));
        return res;
      };
      const s = client({ WebSocket: Stuck, pollTimeout: mode === 'long polling' ? 20 : Infinity });
      if (mode === 'long polling') await waitFor(() => s.connected);
      const slow = s.request('slow');
      await s.request('fast');
      await sleep(50); // the poll is held
      bytes = requests = 0;
      const N = 30;
      for (let n = 0; n < N; n++) assert.equal(await s.request(n % 2 ? 'fast' : 'sync'), big);
      assert.ok(bytes < N * big.length * 1.2, `${bytes} bytes for ${N * big.length}`);
      assert.ok(requests <= N + 3, `${requests} requests`);
      // a new message is not held back by the unacknowledged one
      const t0 = Date.now();
      release('s');
      assert.equal(await slow, 's');
      assert.ok(Date.now() - t0 < 500, `took ${Date.now() - t0} ms`);
    });
  }

  for (const [late, final] of [[false, false], [true, false], [true, true]]) {
    test(`${final ? 'a final refusal' : 'retryAfter'} over the WebSocket ends when HTTP is accepted (${late ? 'late' : 'early'} refusal)`, async () => {
      env = await startServer({ ackDelay: 10 });
      let hellos = 0;
      env.io.use((socket, next) => next(hellos++ === 0 ? busy(final ? undefined : 60000) : undefined));
      env.io.handle('q', () => 1);
      let first = true;
      class LateMessage extends WebSocket {
        set onmessage(fn) {
          const delay = late && first && fn ? 150 : 0;
          first = false;
          super.onmessage = delay ? (e) => setTimeout(() => this.readyState && fn(e), delay) : fn;
        }
        // the close that follows ERROR must not overtake it
        set onclose(fn) {
          super.onclose = late && fn ? (e) => setTimeout(() => fn(e), 200) : fn;
        }
      }
      const s = client({ WebSocket: LateMessage });
      let refused = false;
      s.on('connect_error', (e) => (refused ||= e.message === 'busy'));
      await waitFor(() => (late ? hellos === 1 : refused));
      assert.equal(await s.request('q'), 1);
      assert.equal(refused, !late);
      await waitFor(() => s.transport === 'websocket', 1500);
      assert.equal(refused, !final); // the application would take it for the end
      assert.equal(hellos, 2);
    });
  }

  test('a session closed by the server during long polling makes the attempts available again', async () => {
    env = await startServer({ ackDelay: 10 });
    let opened = 0;
    class Blocked extends BlockedWebSocket { constructor(...a) { super(...a); opened++; } }
    const s = client({
      WebSocket: Blocked, pollAfter: 1, reconnectionAttempts: 3,
      reconnectionDelay: 500, reconnectionDelayMax: 500, randomizationFactor: 0,
    });
    await waitFor(() => s.connected && opened === 4);
    await sleep(60);
    let reason;
    s.on('disconnect', (r) => (reason = r));
    serverSockets()[0]._session.terminate(3, 'buffer overflow', 'overflow');
    await waitFor(() => reason);
    assert.equal(reason, 'buffer overflow');
    let failures = 0;
    globalThis.fetch = async (...a) => {
      if (failures++ === 0) throw new TypeError('fetch failed');
      return realFetch(...a);
    };
    await waitFor(() => s.connected);
    assert.ok(failures >= 2);
    assert.ok(opened > 4);
  });

  for (const mode of ['answers', 'events before long polling', 'long polling']) {
    test(`messages that do not fit in one response are downloaded once: ${mode}`, async () => {
      env = await startServer({ ackDelay: 10, maxPayload: 100000 });
      const N = 20;
      const big = 'x'.repeat(90000);
      env.io.handle('big', async (socket, n) => { await sleep(n * 2); return big + n; });
      env.io.on('connection', (socket) => socket.on('go', () => {
        for (let n = 0; n < N; n++) socket.emit('big', big + n);
      }));
      let bytes = 0;
      globalThis.fetch = async (...a) => {
        const res = await realFetch(...a);
        bytes += Number(res.headers.get('content-length'));
        return res;
      };
      const s = client(mode === 'long polling'
        ? { WebSocket: BlockedWebSocket, pollAfter: 1 } : { WebSocket: Stuck, pollTimeout: Infinity });
      const got = [];
      s.on('big', (x) => got.push(x));
      if (mode === 'long polling') await waitFor(() => s.connected);
      if (mode === 'answers') {
        got.push(...await Promise.all(Array.from({ length: N }, (_, n) => s.request('big', n))));
      } else s.emit('go');
      await waitFor(() => got.length === N);
      await sleep(100);
      assert.deepEqual(got, Array.from({ length: N }, (_, n) => big + n));
      const useful = N * big.length;
      assert.ok(bytes < useful * 1.5, `${bytes} bytes for ${useful}`);
    });
  }
});
