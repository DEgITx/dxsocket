import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { io, RemoteError, SessionLostError, TimeoutError } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

let env;
let proxy;
const sockets = [];

async function setup(opts) {
  env = await startServer({ ackDelay: 10, ...opts });
  return env;
}

/** Client connected directly, or through the proxy when `viaProxy`. */
function client(opts = {}, { viaProxy = false, ns = '' } = {}) {
  const port = viaProxy ? proxy.port : env.port;
  const s = io(`http://127.0.0.1:${port}${ns}`, {
    reconnectionDelay: 20,
    reconnectionDelayMax: 50,
    ackDelay: 10,
    ...opts,
  });
  sockets.push(s);
  return s;
}

const once = (emitter, event) => new Promise((r) => emitter.once(event, (...a) => r(a)));
const nextConnection = () => new Promise((r) => env.io.once('connection', r));

async function waitFor(cond, timeout = 3000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

afterEach(async () => {
  for (const s of sockets.splice(0)) s.disconnect();
  if (proxy) await proxy.close();
  proxy = null;
  if (env) await env.close();
  env = null;
});

describe('client basics', () => {
  test('connects and exchanges events', async () => {
    await setup();
    const conn = nextConnection();
    const s = client({ auth: { user: 'bob' } });
    await once(s, 'connect');
    const socket = await conn;
    assert.equal(s.connected, true);
    assert.equal(s.recovered, false);
    assert.equal(s.id, socket.id);
    assert.equal(s.transport, 'websocket');
    assert.deepEqual(socket.handshake.auth, { user: 'bob' });

    const got = once(socket, 'hello');
    s.emit('hello', { a: 1 }, 'x');
    assert.deepEqual(await got, [{ a: 1 }, 'x']);

    const back = once(s, 'news');
    socket.emit('news', [1, 2]);
    assert.deepEqual(await back, [[1, 2]]);
  });

  test('auth function and query', async () => {
    await setup();
    const conn = nextConnection();
    client({ auth: async () => ({ t: 1 }), query: { v: '2' } });
    const socket = await conn;
    assert.deepEqual(socket.handshake.auth, { t: 1 });
    assert.equal(socket.handshake.query.v, '2');
  });

  test('emits before connect are delivered after it, in order', async () => {
    await setup();
    const got = [];
    env.io.on('connection', (socket) => socket.on('n', (n) => got.push(n)));
    const s = client();
    for (let i = 0; i < 5; i++) s.emit('n', i);
    await waitFor(() => got.length === 5);
    assert.deepEqual(got, [0, 1, 2, 3, 4]);
  });

  test('requests both ways', async () => {
    await setup();
    env.io.handle('sum', (socket, a, b) => a + b);
    env.io.handle('fail', () => { throw new RemoteError('bad', { x: 1 }); });
    env.io.on('connection', (socket) => socket.on('legacy', (p, cb) => cb({ ok: p })));
    const conn = nextConnection();
    const s = client();
    s.handle('confirm', async (q) => `yes: ${q}`);
    const socket = await conn;

    assert.equal(await s.request('sum', 2, 3), 5);
    await assert.rejects(s.request('fail'), (e) => e instanceof RemoteError && e.message === 'bad' && e.data.x === 1);
    await assert.rejects(s.request('nope'), (e) => e instanceof RemoteError && e.code === 'NO_HANDLER');
    assert.deepEqual(await s.emitWithAck('legacy', 7), { ok: 7 });
    assert.deepEqual(await new Promise((r) => s.emit('legacy', 8, r)), { ok: 8 });
    assert.deepEqual(
      await new Promise((r) => s.timeout(1000).emit('legacy', 9, (err, res) => r([err, res]))),
      [null, { ok: 9 }],
    );
    env.io.handle('slow', () => new Promise(() => {}));
    await assert.rejects(s.timeout(30).request('slow'), TimeoutError);

    assert.equal(await socket.request('confirm', 'q'), 'yes: q');
    await assert.rejects(socket.request('unknown'), (e) => e.code === 'NO_HANDLER');
  });

  test('onAny observes but does not answer requests (NO_HANDLER both ways)', async () => {
    await setup();
    const serverSeen = [];
    env.io.on('connection', (socket) => {
      socket.onAny((ev, ...args) => serverSeen.push([ev, typeof args[args.length - 1]]));
      socket.on('legacy', (p, cb) => cb(p + 1));
    });
    const conn = nextConnection();
    const s = client();
    const clientSeen = [];
    s.onAny((ev) => clientSeen.push(ev));
    const socket = await conn;

    await assert.rejects(s.timeout(2000).request('nope'), (e) => e instanceof RemoteError && e.code === 'NO_HANDLER');
    assert.equal(await s.request('legacy', 1), 2);
    s.emit('plain', 1);
    await waitFor(() => serverSeen.length === 2);
    // the request with a listener reaches onAny with its ack function, as in socket.io
    assert.deepEqual(serverSeen, [['legacy', 'function'], ['plain', 'number']]);

    await assert.rejects(socket.timeout(2000).request('nope'), (e) => e instanceof RemoteError && e.code === 'NO_HANDLER');
    socket.emit('news', 1);
    await waitFor(() => clientSeen.length === 1);
    assert.deepEqual(clientSeen, ['news']);
  });

  test('binary payloads', async () => {
    await setup();
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    const got = once(socket, 'up');
    s.emit('up', { chunk: new Uint8Array([1, 2, 3]) });
    const [payload] = await got;
    assert.ok(Buffer.isBuffer(payload.chunk));
    const down = once(s, 'down');
    socket.emit('down', Buffer.from([9]));
    const [data] = await down;
    assert.ok(data instanceof Uint8Array);
    assert.deepEqual([...data], [9]);
  });

  test('namespaces', async () => {
    await setup();
    const admin = new Promise((r) => env.io.of('/admin').once('connection', r));
    const s = client({}, { ns: '/admin' });
    await once(s, 'connect');
    assert.equal((await admin).nsp.name, '/admin');
  });

  test('middleware refusal → connect_error, no reconnection', async () => {
    await setup();
    env.io.use((socket, next) => {
      const err = new Error('not authorized');
      err.data = { code: 401 };
      next(err);
    });
    const s = client();
    const [err] = await once(s, 'connect_error');
    assert.equal(err.message, 'not authorized');
    assert.deepEqual(err.data, { code: 401 });
    assert.equal(s.active, false);
  });

  test('server disconnect: no reconnection; client disconnect ends the session', async () => {
    await setup();
    let conn = nextConnection();
    const a = client();
    let socket = await conn;
    await once(a, 'connect');
    const pending = a.request('never');
    env.io.handle('never', () => new Promise(() => {}));
    const reason = once(a, 'disconnect');
    socket.disconnect();
    assert.deepEqual(await reason, ['io server disconnect']);
    assert.equal(a.active, false);
    await assert.rejects(pending, SessionLostError);

    conn = nextConnection();
    const b = client();
    socket = await conn;
    await once(b, 'connect');
    const serverReason = once(socket, 'disconnect');
    b.disconnect();
    assert.deepEqual(await serverReason, ['client namespace disconnect']);
  });
});

describe('reconnection and recovery', () => {
  test('transport loss: resume, exactly-once delivery both ways', async () => {
    await setup();
    proxy = await startProxy(env.port);
    let connections = 0;
    const serverGot = [];
    env.io.on('connection', (socket) => {
      connections++;
      socket.on('c', (n) => serverGot.push(n));
    });
    const conn = nextConnection();
    const s = client({}, { viaProxy: true });
    const socket = await conn;
    await once(s, 'connect');
    const clientGot = [];
    s.on('srv', (n) => clientGot.push(n));
    const events = [];
    s.on('disconnect', (r) => events.push(`disconnect:${r}`));
    s.on('connect', () => events.push(`connect:${s.recovered}`));

    socket.emit('srv', 1);
    s.emit('c', 1);
    await waitFor(() => clientGot.length === 1 && serverGot.length === 1);

    proxy.kill();
    await waitFor(() => socket.transport !== 'websocket' && !s.connected);
    socket.emit('srv', 2);
    socket.emit('srv', 3);
    s.emit('c', 2);
    s.emit('c', 3);

    // (2 and 3 may already travel over HTTP before the WebSocket is back)
    await waitFor(() => clientGot.length === 3 && serverGot.length === 3 && s.connected);
    assert.deepEqual(clientGot, [1, 2, 3]);
    assert.deepEqual(serverGot, [1, 2, 3]);
    assert.equal(connections, 1);
    assert.equal(s.recovered, true);
    assert.deepEqual(events, ['disconnect:transport close', 'connect:true']);
  });

  test('black-holed transport: probe() detects it and recovers lost messages', async () => {
    await setup();
    proxy = await startProxy(env.port);
    const conn = nextConnection();
    const s = client({ probeTimeout: 100 }, { viaProxy: true });
    const socket = await conn;
    await once(s, 'connect');
    const got = [];
    s.on('srv', (n) => got.push(n));

    proxy.blackhole(true);
    socket.emit('srv', 1); // written into a dead connection
    socket.emit('srv', 2);
    await sleep(50);
    assert.deepEqual(got, []);
    const reconnected = once(s, 'connect');
    s.probe();
    await sleep(150);
    proxy.blackhole(false); // new connections work again
    proxy.kill();
    await reconnected;
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, [1, 2]);
    assert.equal(s.recovered, true);
  });

  test('pending requests survive a reconnect', async () => {
    await setup();
    proxy = await startProxy(env.port);
    let release;
    env.io.handle('slow', () => new Promise((r) => (release = r)));
    const s = client({}, { viaProxy: true });
    await once(s, 'connect');
    const p = s.request('slow');
    await waitFor(() => release);
    proxy.kill();
    await waitFor(() => !s.connected);
    release('done');
    assert.equal(await p, 'done');
  });

  test('expired session: explicit loss, unsent messages carried over, unacked dropped', async () => {
    await setup({ sessionTimeout: 100, pingInterval: 100, pingTimeout: 100 });
    proxy = await startProxy(env.port);
    const dropped = [];
    const sessions = [];
    env.io.on('connection', (socket) => {
      const got = [];
      sessions.push({ socket, got });
      socket.on('c', (n) => got.push(n));
    });
    const s = client({ onDrop: (lost) => dropped.push(...lost) }, { viaProxy: true });
    await once(s, 'connect');
    const firstId = s.id;

    proxy.refuse(true);
    proxy.kill();
    await waitFor(() => !s.connected);
    s.emit('c', 'queued while offline');
    const pending = s.request('c', 'request while offline');
    await waitFor(() => sessions[0].socket.disconnected, 2000);

    const reconnected = once(s, 'connect');
    proxy.refuse(false);
    await reconnected;
    assert.equal(s.recovered, false);
    assert.equal(s.lostReason, 'expired');
    assert.notEqual(s.id, firstId);
    await waitFor(() => sessions.length === 2 && sessions[1].got.length === 2);
    assert.deepEqual(sessions[1].got, ['queued while offline', 'request while offline']);
    assert.deepEqual(dropped, []);
    pending.catch(() => {});
  });

  test('buffered binary is a snapshot: changing the buffer after emit, then a session loss', async () => {
    await setup({ sessionTimeout: 100, pingInterval: 100, pingTimeout: 100 });
    proxy = await startProxy(env.port);
    const sessions = [];
    env.io.on('connection', (socket) => {
      const got = [];
      sessions.push({ socket, got });
      socket.on('bin', (b) => got.push([...b]));
    });
    const s = client({}, { viaProxy: true });
    await once(s, 'connect');
    proxy.refuse(true);
    proxy.kill();
    await waitFor(() => !s.connected);
    const buf = new Uint8Array([1, 2, 3]);
    s.emit('bin', buf); // never transmitted: re-sequenced into the new session
    buf.fill(0); // the application reuses its buffer
    await waitFor(() => sessions[0].socket.disconnected, 2000);
    const reconnected = once(s, 'connect');
    proxy.refuse(false);
    await reconnected;
    assert.equal(s.recovered, false);
    await waitFor(() => sessions.length === 2 && sessions[1].got.length === 1);
    assert.deepEqual(sessions[1].got, [[1, 2, 3]]);
  });

  test('message sent but not acknowledged before the session is lost is dropped and reported', async () => {
    await setup({ sessionTimeout: 100, pingInterval: 100, pingTimeout: 100 });
    proxy = await startProxy(env.port);
    const dropped = [];
    const s = client({ onDrop: (lost) => dropped.push(...lost) }, { viaProxy: true });
    await once(s, 'connect');
    proxy.blackhole(true);
    s.emit('c', 'into the void'); // transmitted, never acknowledged
    const pending = s.request('c', 'void request');
    await sleep(20);
    proxy.refuse(true);
    proxy.kill();
    proxy.blackhole(false);
    await waitFor(() => !s.connected);
    await sleep(300); // session expires on the server
    proxy.refuse(false);
    await once(s, 'connect');
    assert.equal(s.recovered, false);
    await assert.rejects(pending, SessionLostError);
    assert.deepEqual(dropped.map((d) => d.args[0]), ['into the void']);
  });

  test('client detects a silent server by heartbeat timeout', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50 });
    proxy = await startProxy(env.port);
    const s = client({}, { viaProxy: true });
    await once(s, 'connect');
    const reason = once(s, 'disconnect');
    proxy.stall(2000); // the server drops its side; the client side stays open but silent
    assert.deepEqual(await reason, ['ping timeout']);
    await once(s, 'connect');
    assert.equal(s.recovered, true);
  });

  test('server restart: session lost, client reconnects to a new session', async () => {
    await setup();
    const port = env.port;
    const s = client();
    await once(s, 'connect');
    const disconnected = once(s, 'disconnect');
    await env.close();
    assert.deepEqual(await disconnected, ['server shutting down']);
    // a new server on the same port
    const { createServer } = await import('node:http');
    const { Server } = await import('../src/server/index.js');
    const http = createServer();
    const io2 = new Server(http);
    await new Promise((r) => http.listen(port, '127.0.0.1', r));
    env = { close: () => new Promise((r) => io2.close(() => r())) };
    await once(s, 'connect');
    assert.equal(s.recovered, false);
    assert.equal(s.lostReason, 'server shutting down');
  });
});

describe('answers and session loss', () => {
  test('a late answer of a lost session does not answer a request of the new one', async () => {
    await setup();
    const s = client();
    const release = {};
    s.handle('q', (x) => new Promise((resolve, reject) => (release[x] = { resolve, reject })));
    for (const [n, settle] of [['resolve', (r) => r.resolve('stale')], ['reject', (r) => r.reject(new RemoteError('stale'))]]) {
      let socket = s.connected ? [...env.io.sockets.sockets.values()][0] : await nextConnection();
      const old = socket.request('q', `old-${n}`);
      old.catch(() => {});
      await waitFor(() => release[`old-${n}`]);
      const next = nextConnection();
      socket._session.terminate(3, 'policy');
      await assert.rejects(old, SessionLostError);
      socket = await next;
      const fresh = socket.request('q', `new-${n}`); // the same seq as the old request
      await waitFor(() => release[`new-${n}`]);
      settle(release[`old-${n}`]);
      await sleep(50);
      release[`new-${n}`].resolve('fresh');
      assert.equal(await fresh, 'fresh');
      await waitFor(() => s.connected);
    }
  });
});

describe('events and handle()', () => {
  test('an event from the server without a listener goes to handle()', async () => {
    await setup();
    const conn = nextConnection();
    const s = client();
    const log = [];
    s.handle('job', (x) => { log.push(['handler', x]); return 'ignored'; });
    s.handle('both', () => log.push(['handler']));
    s.on('both', () => log.push(['listener']));
    const socket = await conn;
    socket.emit('job', 1);
    socket.emit('both');
    await waitFor(() => log.length === 2);
    assert.deepEqual(log, [['handler', 1], ['listener']]);
    assert.equal(await socket.request('job', 2), 'ignored');
  });

  test('a RemoteError of a handler run for an event is ignored, other errors are reported', async () => {
    const errors = [];
    await setup({ onError: (err) => errors.push(err.message) });
    const conn = nextConnection();
    const s = client();
    const fail = {
      sync: () => { throw new RemoteError('expected'); },
      async: async () => { throw new RemoteError('expected'); },
    };
    let calls = 0;
    for (const [name, fn] of Object.entries(fail)) {
      env.io.handle(name, () => { calls++; return fn(); });
      s.handle(name, () => { calls++; return fn(); });
    }
    env.io.handle('bug', () => { throw new Error('bug'); });
    const socket = await conn;
    for (const name of Object.keys(fail)) {
      socket.emit(name); // an uncaught exception in the client would fail the test
      s.emit(name);
      await assert.rejects(socket.request(name), RemoteError);
    }
    s.emit('bug');
    await waitFor(() => calls === 6 && errors.length > 0);
    await sleep(20);
    assert.deepEqual(errors, ['bug']);
  });
});
