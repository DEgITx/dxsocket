// Mobile-life scenarios: page frozen in the bfcache, network switch, long offline periods,
// buffer limits. Page events are simulated with a fake window/document (EventTargets), so the
// client's lifecycle code runs exactly as in a browser.

import { test, describe, before, after, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { io } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

let env;
let proxy;
const sockets = [];

const page = {
  window: new EventTarget(),
  document: Object.assign(new EventTarget(), { visibilityState: 'visible' }),
  /** @param {boolean} persisted */
  hide(persisted) {
    this.window.dispatchEvent(Object.assign(new Event('pagehide'), { persisted }));
  },
  /** @param {boolean} persisted */
  show(persisted) {
    this.window.dispatchEvent(Object.assign(new Event('pageshow'), { persisted }));
  },
  online() {
    this.window.dispatchEvent(new Event('online'));
  },
  /** @param {'visible' | 'hidden'} state */
  visibility(state) {
    this.document.visibilityState = state;
    this.document.dispatchEvent(new Event('visibilitychange'));
  },
};

before(() => {
  globalThis.window = page.window;
  globalThis.document = page.document;
});

after(() => {
  delete globalThis.window;
  delete globalThis.document;
});

afterEach(async () => {
  for (const s of sockets.splice(0)) s.disconnect();
  if (proxy) await proxy.close();
  proxy = null;
  if (env) await env.close();
  env = null;
});

async function setup(opts) {
  env = await startServer({ ackDelay: 10, ...opts });
  proxy = await startProxy(env.port);
  return env;
}

function client(opts = {}) {
  const s = io(`http://127.0.0.1:${proxy.port}`, {
    reconnectionDelay: 20,
    reconnectionDelayMax: 50,
    ackDelay: 10,
    probeTimeout: 100,
    ...opts,
  });
  sockets.push(s);
  return s;
}

const once = (emitter, event) => new Promise((r) => emitter.once(event, (...a) => r(a)));
const nextConnection = () => new Promise((r) => env.io.once('connection', r));
const range = (n) => Array.from({ length: n }, (_, i) => i);

async function waitFor(cond, timeout = 3000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

describe('scenarios', { timeout: 10000 }, () => {
  test('page frozen in the bfcache: the session waits; pageshow resumes and delivers everything', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const got = [];
    s.on('srv', (n) => got.push(n));
    const serverEvents = [];
    socket.on('suspend', () => serverEvents.push('suspend'));
    socket.on('resume', () => serverEvents.push('resume'));
    const clientEvents = [];
    s.on('disconnect', (r) => clientEvents.push(`disconnect:${r}`));
    s.on('connect', () => clientEvents.push(`connect:${s.recovered}`));

    page.hide(true);
    assert.equal(s.connected, false);
    for (let i = 0; i < 300; i++) socket.emit('srv', i);
    s.emit('cli', 'while frozen'); // buffered, not sent: the page is frozen
    await sleep(300); // several heartbeat periods: no reconnect attempts while frozen
    assert.equal(proxy.connections, 0);
    assert.equal(socket.connected, false);
    assert.deepEqual(serverEvents, ['suspend']);

    const fromClient = once(socket, 'cli');
    page.show(true);
    await waitFor(() => got.length === 300 && s.connected);
    assert.deepEqual(got, range(300));
    assert.deepEqual(await fromClient, ['while frozen']);
    assert.equal(s.recovered, true);
    assert.equal(s.lostReason, undefined);
    assert.deepEqual(serverEvents, ['suspend', 'resume']);
    assert.deepEqual(clientEvents, ['disconnect:transport close', 'connect:true']);
  });

  test('page frozen past sessionTimeout: explicit loss on pageshow, a new session', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50, sessionTimeout: 150 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const firstId = s.id;
    const ended = once(socket, 'disconnect');
    page.hide(true);
    assert.deepEqual(await ended, ['session timeout']);
    const second = nextConnection();
    page.show(true);
    await once(s, 'connect');
    assert.equal(s.recovered, false);
    assert.equal(s.lostReason, 'expired');
    assert.notEqual(s.id, firstId);
    assert.equal((await second).id, s.id);
  });

  test('pagehide without bfcache ends the session at once', async () => {
    await setup();
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const ended = once(socket, 'disconnect');
    page.hide(false);
    assert.deepEqual(await ended, ['client namespace disconnect']);
  });

  test('network switch: the old path goes half-open; "online" moves to a new connection', async () => {
    // a long heartbeat: without the probe the client would wait ~50 s to notice
    await setup({ pingInterval: 25000, pingTimeout: 25000 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const got = [];
    s.on('srv', (n) => got.push(n));
    const serverGot = [];
    socket.on('cli', (n) => serverGot.push(n));

    proxy.stall(60000); // the old route silently swallows everything, both ways
    socket.emit('srv', 0);
    socket.emit('srv', 1);
    s.emit('cli', 0);
    await sleep(30);
    const t0 = Date.now();
    page.online();
    await waitFor(() => got.length === 2 && serverGot.length === 1 && s.connected);
    assert.ok(Date.now() - t0 < 1000, 'switched without waiting for the heartbeat');
    socket.emit('srv', 2);
    s.emit('cli', 1);
    await waitFor(() => got.length === 3 && serverGot.length === 2);
    assert.deepEqual(got, [0, 1, 2]);
    assert.deepEqual(serverGot, [0, 1]);
    assert.equal(s.recovered, true);
    assert.equal(socket.transport, 'websocket');
  });

  test('page events do not cut the retryAfter of a refusal short', async () => {
    await setup();
    let refused = 0;
    let down = true;
    env.io.use((socket, next) => {
      if (!down) return next();
      refused++;
      next(Object.assign(new Error('busy'), { retryAfter: 700 }));
    });
    const s = client();
    s.emit('x');
    await waitFor(() => refused === 2); // over both transports
    const t0 = Date.now();
    await sleep(50);
    for (let i = 0; i < 3; i++) {
      page.online();
      page.visibility('visible');
      page.hide(true);
      await sleep(30);
      page.show(true);
      await sleep(30);
    }
    assert.equal(refused, 2);
    down = false;
    await waitFor(() => s.connected);
    assert.ok(Date.now() - t0 >= 650, `${Date.now() - t0} ms`);
  });

  test('after a long sleep of the device the retryAfter has passed, whatever the timers say', async () => {
    await setup();
    let refused = 0;
    env.io.use((socket, next) => next(refused++ < 2
      ? Object.assign(new Error('busy'), { retryAfter: 60000 }) : undefined));
    const s = client();
    s.emit('x');
    await waitFor(() => refused === 2);
    await sleep(50);
    const now = Date.now;
    try {
      Date.now = () => now() + 120000;
      page.visibility('visible');
      await waitFor(() => s.connected);
    } finally {
      Date.now = now;
    }
  });

  test('returning to a visible tab probes a dead transport', async () => {
    await setup({ pingInterval: 25000, pingTimeout: 25000 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const got = [];
    s.on('srv', (n) => got.push(n));
    page.visibility('hidden');
    proxy.stall(60000);
    socket.emit('srv', 'missed');
    await sleep(30);
    page.visibility('visible');
    await waitFor(() => got.length === 1 && s.connected);
    assert.deepEqual(got, ['missed']);
    assert.equal(s.recovered, true);
  });

  test('long offline period with heavy server traffic: everything buffered and delivered', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50, sessionTimeout: 5000 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    const got = [];
    s.on('srv', (n) => got.push(n));
    proxy.refuse(true);
    proxy.kill();
    await waitFor(() => !s.connected);
    for (let i = 0; i < 900; i++) socket.emit('srv', i, 'x'.repeat(100));
    await sleep(400); // the client keeps retrying and failing
    assert.equal(socket.connected, false);
    proxy.refuse(false);
    await waitFor(() => got.length === 900 && s.connected, 5000);
    assert.deepEqual(got, range(900));
    assert.equal(s.recovered, true);
  });

  test('server buffer overflow while offline: explicit loss, a new session', async () => {
    await setup({ pingInterval: 50, pingTimeout: 50, maxBufferedMessages: 50 });
    const conn = nextConnection();
    const s = client();
    const socket = await conn;
    await once(s, 'connect');
    proxy.refuse(true);
    proxy.kill();
    await waitFor(() => !s.connected);
    const ended = once(socket, 'disconnect');
    for (let i = 0; i < 51; i++) socket.emit('srv', i);
    assert.deepEqual(await ended, ['buffer overflow']);
    const got = [];
    s.on('srv', (n) => got.push(n));
    const second = nextConnection();
    proxy.refuse(false);
    await once(s, 'connect');
    assert.equal(s.recovered, false);
    assert.equal(s.lostReason, 'overflow');
    (await second).emit('srv', 'fresh');
    await waitFor(() => got.length === 1);
    assert.deepEqual(got, ['fresh']);
  });

  test('client send buffer limit: emit throws, buffered messages are kept', async () => {
    await setup();
    const s = client({ maxBufferedMessages: 5, autoConnect: false });
    for (let i = 0; i < 5; i++) s.emit('cli', i);
    assert.throws(() => s.emit('cli', 5), RangeError);
    const got = [];
    env.io.on('connection', (socket) => socket.on('cli', (n) => got.push(n)));
    s.connect();
    await waitFor(() => got.length === 5);
    assert.deepEqual(got, range(5));
  });
});
