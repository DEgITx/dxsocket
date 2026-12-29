import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { connect } from 'node:net';
import { RawClient, newId, sleep, startServer } from './helpers/raw-client.js';
import { T } from '../src/shared/constants.js';
import { RemoteError, SessionLostError, TimeoutError } from '../src/server/index.js';

let env;
const clients = [];

async function setup(opts) {
  env = await startServer({ ackDelay: 10, ...opts });
  return env;
}

async function client(hello = {}) {
  const c = await RawClient.connect(env.url);
  clients.push(c);
  const welcome = hello === null ? null : await c.hello(hello);
  return { c, welcome };
}

const nextConnection = (nsp = env.io) => new Promise((r) => nsp.once('connection', r));

async function waitFor(cond, timeout = 2000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

afterEach(async () => {
  for (const c of clients.splice(0)) if (c.ws.readyState <= 1) c.ws.close();
  if (env) await env.close();
  env = null;
});

describe('handshake', () => {
  test('new session with server-generated ids', async () => {
    await setup();
    const conn = nextConnection();
    const { welcome } = await client({ auth: { user: 'bob' } });
    assert.equal(welcome[0], T.WELCOME);
    const w = welcome[1];
    assert.equal(w.resumed, false);
    assert.equal(w.ack, 0);
    assert.match(w.sid, /^[A-Za-z0-9_-]{22,}$/);
    assert.match(w.token, /^[A-Za-z0-9_-]{22,}$/);
    assert.equal(w.pingInterval, 25000);
    assert.equal(w.maxPayload, 1024 * 1024);
    const socket = await conn;
    assert.match(w.id, /^[A-Za-z0-9_-]{22,}$/);
    assert.equal(socket.id, w.id);
    assert.notEqual(w.id, w.sid);
    assert.deepEqual(socket.handshake.auth, { user: 'bob' });
    assert.equal(socket.handshake.address, '127.0.0.1');
    assert.equal(socket.connected, true);
    assert.equal(socket.transport, 'websocket');
    assert.ok(socket.rooms.has(socket.id));
  });

  test('client-generated ids', async () => {
    await setup();
    const sid = newId();
    const token = newId();
    const { welcome } = await client({ sid, token, create: true });
    assert.equal(welcome[1].sid, sid);
    assert.equal(welcome[1].token, token);
    assert.equal(welcome[1].resumed, false);
  });

  test('a client-chosen sid gives no access to a room or an id of that name', async () => {
    await setup();
    const room = '507f1f77bcf86cd799439011'; // e.g. a database id: also a valid sid
    const conn = nextConnection();
    const token = newId();
    const { c, welcome } = await client({ sid: room, token, create: true });
    const socket = await conn;
    assert.equal(welcome[1].sid, room);
    assert.notEqual(socket.id, room);
    assert.deepEqual([...socket.rooms], [socket.id]);
    assert.equal(env.io.sockets.sockets.has(room), false);
    env.io.to(room).emit('private');
    await c.nothing(50);
    // the public id works as an address and survives a resume
    const again = await client({ sid: room, token, ack: 0 });
    assert.equal(again.welcome[1].resumed, true);
    assert.equal(again.welcome[1].id, welcome[1].id);
    env.io.to(socket.id).emit('direct');
    assert.deepEqual(await again.c.next(), [T.EVENT, 1, 'direct']);
  });

  test('concurrent creates with the same client id make one session', async () => {
    await setup();
    let connections = 0;
    env.io.use((socket, next) => setTimeout(next, 30));
    env.io.on('connection', () => connections++);
    const sid = newId();
    const token = newId();
    const [a, b] = await Promise.all([
      client({ sid, token, create: true }),
      client({ sid, token, create: true }),
    ]);
    const resumed = [a.welcome[1].resumed, b.welcome[1].resumed].sort();
    assert.deepEqual(resumed, [false, true]);
    assert.equal(a.welcome[1].sid, sid);
    assert.equal(b.welcome[1].sid, sid);
    assert.equal(connections, 1);
  });

  test('malformed ids are refused', async () => {
    await setup();
    const { welcome, c } = await client({ sid: 'short', token: newId(), create: true });
    assert.equal(welcome[0], T.ERROR);
    assert.equal((await c.closed).code, 4403);
  });

  test('middleware refusal sends ERROR with data', async () => {
    await setup();
    env.io.use((socket, next) => {
      if (socket.handshake.auth.token !== 'ok') {
        const err = new Error('not authorized');
        err.data = { retryAfter: 30 };
        return next(err);
      }
      next();
    });
    const bad = await client({ auth: { token: 'nope' } });
    assert.deepEqual(bad.welcome, [T.ERROR, { message: 'not authorized', data: { retryAfter: 30 } }]);
    assert.equal((await bad.c.closed).code, 4403);
    const good = await client({ auth: { token: 'ok' } });
    assert.equal(good.welcome[0], T.WELCOME);
  });

  test('messages before WELCOME are a protocol error', async () => {
    await setup();
    const { c } = await client(null);
    c.send([T.EVENT, 1, 'x']);
    assert.equal((await c.closed).code, 1002);
  });

  test('namespaces', async () => {
    await setup();
    const admin = env.io.of('/admin');
    const conn = nextConnection(admin);
    const { welcome } = await client({ ns: '/admin' });
    assert.equal(welcome[0], T.WELCOME);
    const socket = await conn;
    assert.equal(socket.nsp, admin);
    const unknown = await client({ ns: '/nope' });
    assert.deepEqual(unknown.welcome, [T.ERROR, { message: 'Invalid namespace' }]);
  });
});

describe('events and requests', () => {
  test('events in both directions with acks', async () => {
    await setup();
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;
    const got = [];
    socket.on('chat', (...args) => got.push(args));
    c.send([T.EVENT, 1, 'chat', 'hi', { n: 1 }]);
    c.send([T.EVENT, 2, 'chat', 'again']);
    const ack = await c.next({ raw: true });
    assert.deepEqual(ack, [T.ACK, 2]);
    assert.deepEqual(got, [['hi', { n: 1 }], ['again']]);

    socket.emit('news', { a: 1 }, 2);
    assert.deepEqual(await c.next(), [T.EVENT, 1, 'news', { a: 1 }, 2]);
    assert.equal(socket._session.bufferedCount, 1);
    c.send([T.ACK, 1]);
    await waitFor(() => socket._session.bufferedCount === 0);
  });

  test('duplicates are dropped, gaps close the transport only', async () => {
    await setup();
    const conn = nextConnection();
    const { c, welcome } = await client();
    const socket = await conn;
    let n = 0;
    socket.on('e', () => n++);
    c.send([T.EVENT, 1, 'e']);
    c.send([T.EVENT, 1, 'e']);
    c.send([T.EVENT, 3, 'e']);
    assert.equal((await c.closed).code, 4002);
    assert.equal(n, 1);
    await waitFor(() => !socket.connected);
    assert.equal(socket.disconnected, false);
    const again = await client({ sid: welcome[1].sid, token: welcome[1].token, ack: 0 });
    assert.equal(again.welcome[1].resumed, true);
    assert.equal(again.welcome[1].ack, 1);
  });

  test('request handled by on() listener with callback', async () => {
    await setup();
    env.io.on('connection', (s) => s.on('sum', (a, b, cb) => cb(a + b)));
    const { c } = await client();
    c.send([T.REQUEST, 1, 'sum', 2, 3]);
    assert.deepEqual(await c.next(), [T.REPLY, 1, 1, 5]);
  });

  test('io.handle: value, RemoteError, internal error, no handler', async () => {
    await setup();
    env.io.handle('posts', async (socket, params) => ({ page: params.page, id: socket.id }));
    env.io.handle('find', () => {
      throw new RemoteError('Post not found', { postid: 42 });
    });
    env.io.handle('boom', async () => {
      throw new Error('db down');
    });
    const { c, welcome } = await client();
    c.send([T.REQUEST, 1, 'posts', { page: 2 }]);
    c.send([T.REQUEST, 2, 'find']);
    c.send([T.REQUEST, 3, 'boom']);
    c.send([T.REQUEST, 4, 'missing']);
    const answers = [await c.next(), await c.next(), await c.next(), await c.next()];
    answers.sort((a, b) => a[2] - b[2]);
    assert.deepEqual(answers[0].slice(2), [1, { page: 2, id: welcome[1].id }]);
    assert.deepEqual(answers[1].slice(0, 1).concat(answers[1].slice(2)),
      [T.FAIL, 2, { code: 'APP', message: 'Post not found', data: { postid: 42 } }]);
    assert.deepEqual(answers[2].slice(0, 1).concat(answers[2].slice(2)),
      [T.FAIL, 3, { code: 'INTERNAL', message: 'internal error' }]);
    assert.equal(answers[3][0], T.FAIL);
    assert.equal(answers[3][3].code, 'NO_HANDLER');
    assert.equal(env.errors.length, 1);
    assert.equal(env.errors[0].message, 'db down');
  });

  test('socket.handle takes precedence over io.handle', async () => {
    await setup();
    env.io.handle('who', () => 'namespace');
    env.io.on('connection', (s) => s.handle('who', () => 'socket'));
    const { c } = await client();
    c.send([T.REQUEST, 1, 'who']);
    assert.deepEqual(await c.next(), [T.REPLY, 1, 1, 'socket']);
  });

  test('server-to-client requests: reply, fail, timeout, callback style', async () => {
    await setup();
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;

    const p1 = socket.request('confirm', 'sure?');
    const req1 = await c.next();
    assert.deepEqual(req1, [T.REQUEST, 1, 'confirm', 'sure?']);
    c.send([T.REPLY, 1, 1, 'yes']);
    assert.equal(await p1, 'yes');

    const p2 = socket.request('confirm');
    await c.next();
    c.send([T.FAIL, 2, 2, { code: 'APP', message: 'nope', data: 7 }]);
    await assert.rejects(p2, (err) => err instanceof RemoteError && err.message === 'nope' && err.data === 7);

    const p3 = socket.timeout(50).request('slow');
    await c.next();
    await assert.rejects(p3, TimeoutError);

    const cbArgs = await new Promise((resolve) => {
      socket.timeout(1000).emit('ask', 1, (err, ...args) => resolve([err, ...args]));
      c.next().then((m) => c.send([T.REPLY, 3, m[1], 'a', 'b']));
    });
    assert.deepEqual(cbArgs, [null, 'a', 'b']);
  });

  test('binary in both directions', async () => {
    await setup();
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;
    const got = new Promise((r) => socket.on('file', (meta, data) => r([meta, data])));
    c.send([T.EVENT, 1, 'file', { name: 'a' }, new Uint8Array([1, 2, 3])]);
    const [meta, data] = await got;
    assert.deepEqual(meta, { name: 'a' });
    assert.ok(Buffer.isBuffer(data));
    assert.deepEqual([...data], [1, 2, 3]);
    socket.emit('blob', { nested: [Buffer.from('xyz')] });
    const msg = await c.next();
    assert.equal(Buffer.from(msg[3].nested[0]).toString(), 'xyz');
  });

  test('reserved names and payload limit', async () => {
    await setup({ maxPayload: 1000 });
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;
    assert.throws(() => socket.emit('connect'), /reserved/);
    assert.throws(() => socket.emit('big', 'x'.repeat(2000)), RangeError);
    let fired = false;
    socket.on('disconnect', () => (fired = true));
    c.send([T.EVENT, 1, 'disconnect']);
    await sleep(30);
    assert.equal(fired, false);
  });
});

describe('rooms', () => {
  test('union, except, socket.to and broadcast', async () => {
    await setup();
    const sockets = [];
    env.io.on('connection', (s) => sockets.push(s));
    const cs = [];
    for (let i = 0; i < 4; i++) cs.push((await client()).c);
    await waitFor(() => sockets.length === 4);
    const [a, b, c, d] = sockets;
    a.join('red');
    b.join(['red', 'blue']);
    c.join('blue');
    d.join('green');

    const receivers = async (fn, expected) => {
      fn();
      const got = [];
      for (let i = 0; i < 4; i++) {
        try {
          const m = await cs[i].next({ timeout: 80 });
          got.push(i);
          assert.equal(m[2], 'ev');
        } catch { /* nothing for this one */ }
      }
      assert.deepEqual(got, expected);
    };

    await receivers(() => env.io.to('red').to('blue').emit('ev'), [0, 1, 2]);
    await receivers(() => env.io.to(['red', 'green']).except('blue').emit('ev'), [0, 3]);
    await receivers(() => env.io.except('red').emit('ev'), [2, 3]);
    await receivers(() => b.to('blue').emit('ev'), [2]);
    await receivers(() => a.broadcast.emit('ev'), [1, 2, 3]);
    await receivers(() => env.io.to(d.id).emit('ev'), [3]);
    assert.equal((await env.io.in('blue').fetchSockets()).length, 2);

    env.io.in('green').socketsJoin('red');
    assert.ok(d.rooms.has('red'));
    b.leave('red');
    assert.deepEqual([...env.io.sockets.rooms.get('red')].sort(), [a.id, d.id].sort());
  });
});

describe('sessions', () => {
  test('resume after transport loss retransmits in both directions', async () => {
    await setup();
    const conn = nextConnection();
    const first = await client();
    const { sid, token } = first.welcome[1];
    const socket = await conn;
    socket.data.user = 'bob';
    const events = [];
    socket.on('suspend', (r) => events.push(['suspend', r]));
    socket.on('resume', () => events.push(['resume']));
    socket.on('disconnect', () => events.push(['disconnect']));
    let connections = 0;
    env.io.on('connection', () => connections++);
    const got = [];
    socket.on('msg', (x) => got.push(x));

    socket.emit('n', 1);
    socket.emit('n', 2);
    await first.c.next();
    await first.c.next();
    first.c.send([T.ACK, 1]);
    first.c.send([T.EVENT, 1, 'msg', 'a']);
    await waitFor(() => got.length === 1);
    first.c.ws.close(4100);
    await waitFor(() => !socket.connected);
    socket.emit('n', 3);
    socket.emit('n', 4);

    const second = await client({ sid, token, ack: 2 });
    assert.equal(second.welcome[1].resumed, true);
    assert.equal(second.welcome[1].ack, 1);
    assert.deepEqual(await second.c.next(), [T.EVENT, 3, 'n', 3]);
    assert.deepEqual(await second.c.next(), [T.EVENT, 4, 'n', 4]);
    // the client resends its seq 1 (already accepted) and a new one
    second.c.send([T.EVENT, 1, 'msg', 'a']);
    second.c.send([T.EVENT, 2, 'msg', 'b']);
    await waitFor(() => got.length === 2);
    assert.deepEqual(got, ['a', 'b']);
    assert.equal(socket.data.user, 'bob');
    assert.equal(connections, 0);
    assert.deepEqual(events, [['suspend', 'transport close'], ['resume']]);
    assert.equal(socket.connected, true);
  });

  test('pending server requests survive a reconnect', async () => {
    await setup();
    const conn = nextConnection();
    const first = await client();
    const { sid, token } = first.welcome[1];
    const socket = await conn;
    const p = socket.request('q');
    await first.c.next();
    first.c.ws.close();
    await waitFor(() => !socket.connected);
    const second = await client({ sid, token, ack: 0 });
    const req = await second.c.next();
    assert.deepEqual(req, [T.REQUEST, 1, 'q']);
    second.c.send([T.REPLY, 1, 1, 'late']);
    assert.equal(await p, 'late');
  });

  test('a newer transport replaces a half-open one', async () => {
    await setup();
    const first = await client();
    const { sid, token } = first.welcome[1];
    const second = await client({ sid, token, ack: 0 });
    assert.equal(second.welcome[1].resumed, true);
    assert.equal((await first.c.closed).code, 4001);
  });

  test('unknown, mismatched and expired sessions', async () => {
    await setup({ sessionTimeout: 100, pingInterval: 100, pingTimeout: 100 });
    const unknown = await client({ sid: newId(), token: newId(), ack: 0 });
    assert.equal(unknown.welcome[1].resumed, false);
    assert.equal(unknown.welcome[1].reason, 'unknown');

    const first = await client();
    const { sid, token, id } = first.welcome[1];
    const bad = await client({ sid, token: newId(), ack: 0 });
    assert.equal(bad.welcome[1].resumed, false);
    assert.equal(bad.welcome[1].reason, 'mismatch');
    assert.notEqual(bad.welcome[1].sid, sid);

    const tooFar = await client({ sid, token, ack: 5 });
    assert.equal(tooFar.welcome[1].reason, 'mismatch');

    const socket = (await env.io.fetchSockets()).find((s) => s.id === id);
    const disconnected = new Promise((r) => socket.on('disconnect', r));
    // the replaced transport of `first` is gone; close the one that resumed it, if any
    for (const c of clients) if (c !== unknown.c && c !== bad.c && c !== tooFar.c) c.ws.close();
    assert.equal(await disconnected, 'session timeout');
    const late = await client({ sid, token, ack: 0 });
    assert.equal(late.welcome[1].resumed, false);
    assert.equal(late.welcome[1].reason, 'expired');
  });

  test('heartbeat: silent transports are detached', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50 });
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;
    const ping = await c.next({ raw: true });
    assert.deepEqual(ping, [T.PING, 0]);
    c.autoPong = false;
    const reason = await new Promise((r) => socket.on('suspend', r));
    assert.equal(reason, 'ping timeout');
    assert.equal(socket.disconnected, false);
  });

  test('buffer overflow ends the session', async () => {
    await setup({ maxBufferedMessages: 3 });
    const conn = nextConnection();
    const first = await client();
    const { sid, token } = first.welcome[1];
    const socket = await conn;
    first.c.ws.close();
    await waitFor(() => !socket.connected);
    const disconnected = new Promise((r) => socket.on('disconnect', r));
    for (let i = 0; i < 4; i++) socket.emit('x', i);
    assert.equal(await disconnected, 'buffer overflow');
    const again = await client({ sid, token, ack: 0 });
    assert.equal(again.welcome[1].reason, 'overflow');
  });

  test('client CLOSE ends the session; server disconnect sends CLOSE 0', async () => {
    await setup();
    let conn = nextConnection();
    const a = await client();
    let socket = await conn;
    const reason = new Promise((r) => socket.on('disconnect', r));
    a.c.send([T.CLOSE, 0, '']);
    assert.equal(await reason, 'client namespace disconnect');
    assert.equal(env.io.sockets.sockets.size, 0);

    conn = nextConnection();
    const b = await client();
    socket = await conn;
    socket.disconnect();
    assert.deepEqual(await b.c.next(), [T.CLOSE, 0, 'server namespace disconnect']);
    assert.equal((await b.c.closed).code, 1000);
  });

  test('pending requests fail with SessionLostError when the session ends', async () => {
    await setup();
    const conn = nextConnection();
    await client();
    const socket = await conn;
    const p = socket.request('q');
    socket.disconnect();
    await assert.rejects(p, SessionLostError);
  });

  test('server close sends CLOSE 1', async () => {
    await setup();
    const { c } = await client();
    const closing = env.close();
    env = null;
    assert.deepEqual(await c.next(), [T.CLOSE, 1, 'server shutting down']);
    await closing;
  });
});

describe('data in the same packet as the upgrade request', () => {
  /** Sends the upgrade request and one masked text frame in a single write. */
  function upgradeWith(port, text) {
    const payload = Buffer.from(text); // the mask is zero
    const sock = connect(port, '127.0.0.1');
    sock.on('error', () => {});
    let received = '';
    sock.on('data', (d) => (received += d.toString('latin1')));
    sock.write(Buffer.concat([
      Buffer.from('GET /dxsocket HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n' +
        'Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n' +
        'Sec-WebSocket-Protocol: dxsocket.1\r\n\r\n'),
      Buffer.from([0x81, 0x80 | payload.length, 0, 0, 0, 0]),
      payload,
    ]));
    return { sock, received: () => received };
  }

  for (const [name, text] of [['malformed message', 'x'], ['message before HELLO', '[6,0]'], ['bad HELLO', '[0,{"ns":1}]']]) {
    test(`${name}: only that connection is closed`, async () => {
      const srv = await startServer();
      try {
        const c = upgradeWith(srv.port, text);
        await new Promise((r) => c.sock.on('close', r));
        assert.match(c.received(), /^HTTP\/1\.1 101 /);
        const ok = await RawClient.connect(srv.url);
        assert.equal((await ok.hello())[0], T.WELCOME);
        assert.deepEqual(srv.errors, []);
      } finally {
        await srv.close();
      }
    });
  }

  test('HELLO is processed', async () => {
    const srv = await startServer();
    try {
      const connected = new Promise((r) => srv.io.once('connection', r));
      const c = upgradeWith(srv.port, '[0,{}]');
      await connected;
      await sleep(20);
      assert.match(c.received(), /"resumed":false/);
      c.sock.destroy();
    } finally {
      await srv.close();
    }
  });
});

describe('sessions that were never created', () => {
  test('rooms joined in a middleware are left when the client is refused or gone', async () => {
    await setup();
    const seen = [];
    env.io.use((socket, next) => {
      socket.join('news');
      seen.push(socket);
      const { mode } = socket.handshake.auth;
      if (mode === 'refuse') next(new Error('no'));
      else if (mode === 'disconnect') next(void socket.disconnect());
      else setTimeout(next, 50); // the client leaves meanwhile
    });
    let connections = 0;
    env.io.on('connection', () => connections++);
    for (const mode of ['refuse', 'disconnect']) {
      const { welcome } = await client({ auth: { mode } });
      assert.equal(welcome[0], T.ERROR);
    }
    const { c } = await client(null);
    c.send([T.HELLO, { auth: { mode: 'leave' } }]);
    await waitFor(() => seen.length === 3);
    c.ws.close();
    await sleep(120);
    assert.equal(connections, 0);
    assert.equal(env.io.sockets.sockets.size, 0);
    assert.equal(env.io.sockets.rooms.size, 0);
    // a middleware that goes on after the refusal cannot bring the socket back
    for (const socket of seen) {
      assert.equal(socket.disconnected, true);
      socket.join('news');
      assert.equal(socket.emit('x'), false);
    }
    assert.equal(env.io.sockets.rooms.size, 0);
  });
});

describe('a middleware that fails without a reason', () => {
  for (const [name, fn] of [
    ['Promise.reject()', () => Promise.reject()],
    ['async throw null', async () => { throw null; }],
    ['throw undefined', () => { throw undefined; }],
    ['throw ""', () => { throw ''; }],
  ]) {
    test(`${name} refuses the client for good`, async () => {
      await setup();
      let connections = 0;
      env.io.on('connection', () => connections++);
      env.io.use(fn);
      const { c } = await client(null);
      c.send([T.HELLO, {}]);
      assert.deepEqual(await c.next(), [T.ERROR, { message: 'connection refused' }]);
      assert.equal(connections, 0);
      assert.equal(env.io.sockets.sockets.size, 0);
    });
  }
});

describe('a middleware that does not call next()', () => {
  test('is a temporary refusal after middlewareTimeout, and the client can get in later', async () => {
    await setup({ middlewareTimeout: 80 });
    let calls = 0;
    let second = 0;
    let lateNext;
    env.io.use((socket, next) => {
      socket.join('news');
      if (calls++ === 0) lateNext = next;
      else next();
    });
    env.io.use((socket, next) => { second++; next(); });
    const hello = { sid: newId(), token: newId(), create: true };
    const { c } = await client(null);
    c.send([T.HELLO, hello]);
    await waitFor(() => lateNext);
    assert.equal(env.io.sockets.rooms.get('news').size, 1);
    const other = await client(null); // waits for the first one
    other.c.send([T.HELLO, hello]);
    assert.deepEqual(await c.next(), [T.ERROR, { message: 'middleware timeout', retryAfter: 0 }]);
    assert.equal((await other.c.next())[0], T.WELCOME);
    assert.match(env.errors.splice(0).map((e) => e.message).join(), /not called next\(\) within 80 ms/);
    lateNext();
    await sleep(20);
    assert.equal(second, 1); // the chain that timed out does not go on
    assert.equal(env.io.sockets.sockets.size, 1);
    assert.equal(env.io.sockets.rooms.get('news').size, 1);
  });

  test('Infinity turns the limit off', async () => {
    await setup({ middlewareTimeout: Infinity });
    env.io.use((socket, next) => setTimeout(next, 60));
    const { welcome } = await client();
    assert.equal(welcome[0], T.WELCOME);
  });
});

describe('overflow while a middleware is running', () => {
  test('is a temporary refusal', async () => {
    await setup({ maxBufferedMessages: 5 });
    let release;
    env.io.use((socket, next) => {
      socket.join('news');
      release = next;
    });
    const { c } = await client(null);
    c.send([T.HELLO, {}]);
    await waitFor(() => release);
    for (let i = 0; i < 6; i++) env.io.to('news').emit('n', i);
    release();
    assert.deepEqual(await c.next(), [T.ERROR, { message: 'buffer overflow', retryAfter: 0 }]);
    assert.equal(env.io.sockets.rooms.size, 0);
  });
});

describe('default limits', () => {
  test('several replies near maxPayload fit in the outbound buffer', async () => {
    await setup({ maxPayload: 6 * 1024 * 1024 });
    const big = 'x'.repeat(5.9 * 1024 * 1024);
    env.io.handle('big', () => big);
    const { c } = await client();
    for (let i = 1; i <= 3; i++) c.send([T.REQUEST, i, 'big']);
    for (let i = 1; i <= 3; i++) {
      const m = await c.next({ timeout: 5000 });
      assert.deepEqual([m[0], m[2], m[3]?.length], [T.REPLY, i, big.length]);
    }
  });
});

describe('events and shared handlers', () => {
  test('an event without a listener goes to handle(); on() listeners take precedence', async () => {
    await setup();
    const log = [];
    env.io.handle('shared', (socket, x) => { log.push(['shared', socket.id, x]); return 'ignored'; });
    env.io.handle('both', () => log.push(['handler']));
    env.io.handle('bad', async () => { throw new Error('boom'); });
    const conn = nextConnection();
    const { c } = await client();
    const socket = await conn;
    socket.handle('own', (x) => { log.push(['own', x]); });
    socket.on('both', () => log.push(['listener']));
    c.send([T.EVENT, 1, 'shared', 1]);
    c.send([T.EVENT, 2, 'own', 2]);
    c.send([T.EVENT, 3, 'both']);
    c.send([T.EVENT, 4, 'bad']);
    c.send([T.VOLATILE, 'own', 5]);
    await waitFor(() => log.length === 4 && env.errors.length === 1);
    assert.deepEqual(log, [['shared', socket.id, 1], ['own', 2], ['listener'], ['own', 5]]);
    assert.equal(env.errors[0].message, 'boom');
    await c.nothing(50); // events are never answered
  });
});
