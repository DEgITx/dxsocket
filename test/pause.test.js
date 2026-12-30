// `pause()` / `resume()`: no connection while nobody looks at the application, nothing is lost.

import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { io } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

let env;
let proxy;
const cleanup = [];

afterEach(async () => {
  for (const fn of cleanup.splice(0).reverse()) await fn();
});

/** A connected client; `before` prepares the server. */
async function setup({ server, client, before } = {}) {
  env = await startServer({ ackDelay: 10, pingInterval: 50, pingTimeout: 50, ...server });
  cleanup.push(() => env.close());
  proxy = await startProxy(env.port);
  cleanup.push(() => proxy.close());
  before?.();
  const connection = new Promise((r) => env.io.once('connection', r));
  const s = io(`http://127.0.0.1:${proxy.port}`, {
    reconnectionDelay: 20, reconnectionDelayMax: 50, ackDelay: 10, probeTimeout: 100, ...client,
  });
  cleanup.push(() => s.disconnect());
  const events = [];
  s.on('connect', () => events.push(`connect:${s.recovered}`));
  s.on('disconnect', (reason) => events.push(`disconnect:${reason}`));
  await once(s, 'connect');
  return { s, socket: await connection, events };
}

const once = (emitter, event) => new Promise((r) => emitter.once(event, (...a) => r(a)));
const range = (n) => Array.from({ length: n }, (_, i) => i);

async function waitFor(cond, timeout = 3000) {
  const deadline = Date.now() + timeout;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(5);
  }
}

/** Open connections, without the idle ones that `fetch` keeps for later. */
const websockets = () => [...env.io.sockets.sockets.values()].filter((x) => x._session.ws).length;

/** Counts requests of the client over HTTP. */
function countFetches() {
  const real = globalThis.fetch;
  const counter = { n: 0 };
  globalThis.fetch = (...args) => {
    counter.n++;
    return real(...args);
  };
  cleanup.push(() => { globalThis.fetch = real; });
  return counter;
}

describe('pause', { timeout: 10000 }, () => {
  test('no connection and no traffic while paused; resume delivers what has been waiting', async () => {
    const { s, socket, events } = await setup();
    const fetches = countFetches();
    const got = [];
    s.on('srv', (n) => got.push(n));
    s.pause();
    await waitFor(() => websockets() === 0);
    assert.equal(s.connected, false);
    assert.equal(s.active, true);
    for (let i = 0; i < 100; i++) socket.emit('srv', i);
    s.probe(); // page events change nothing
    await sleep(300); // several heartbeats
    assert.equal(websockets(), 0);
    assert.equal(fetches.n, 0);
    assert.deepEqual(got, []);

    s.resume();
    await waitFor(() => got.length === 100);
    assert.deepEqual(got, range(100));
    assert.equal(s.recovered, true);
    assert.deepEqual(events, ['connect:false', 'disconnect:paused', 'connect:true']);
  });

  test('works on what is not finished before it lets the connection go', async () => {
    let finish;
    const { s } = await setup({
      before: () => env.io.handle('slow', () => new Promise((r) => { finish = r; })),
    });
    const answer = s.request('slow');
    await waitFor(() => finish);
    s.pause();
    await sleep(250); // several heartbeats
    assert.equal(s.connected, true);
    finish('done');
    assert.equal(await answer, 'done');
    await waitFor(() => websockets() === 0 && !s.connected);
  });

  test('messages sent during the pause are delivered over HTTP, then it is quiet again', async () => {
    const { s, socket, events } = await setup({
      before: () => env.io.handle('double', async (_, n) => {
        await sleep(30);
        return n * 2;
      }),
    });
    const got = [];
    socket.on('cli', (n) => got.push(n));
    s.pause();
    await waitFor(() => websockets() === 0);
    const fetches = countFetches();
    s.emit('cli', 1);
    assert.equal(await s.request('double', 21), 42);
    await waitFor(() => got.length === 1);
    const used = fetches.n;
    assert.ok(used >= 1 && used <= 3, `${used} requests`);
    await sleep(300);
    assert.equal(fetches.n, used, 'no polling');
    assert.equal(websockets(), 0);
    assert.deepEqual(events, ['connect:false', 'disconnect:paused']);
  });

  test('without HTTP a message opens the WebSocket for a moment', async () => {
    const { s } = await setup({
      client: { http: false },
      before: () => env.io.handle('double', (_, n) => n * 2),
    });
    s.pause();
    await waitFor(() => websockets() === 0);
    assert.equal(await s.request('double', 21), 42);
    await waitFor(() => websockets() === 0 && !s.connected);
    await sleep(100);
    assert.equal(websockets(), 0);
  });

  test('offline during the pause: the message waits for the network', async () => {
    const { s, socket } = await setup({ server: { pingInterval: 5000 } });
    s.pause();
    await waitFor(() => websockets() === 0);
    proxy.refuse(true);
    proxy.kill();
    s.emit('cli', 'late');
    await sleep(200);
    const arrived = once(socket, 'cli');
    proxy.refuse(false);
    assert.deepEqual(await arrived, ['late']);
    assert.equal(websockets(), 0);
  });

  test('long polling stops too', async () => {
    const { s, socket } = await setup({
      server: { pingInterval: 5000 },
      client: { pollAfter: 1, WebSocket: /** @type {any} */ (class { constructor() { throw new Error('blocked'); } }) },
    });
    assert.equal(s.transport, 'http');
    s.pause();
    await waitFor(() => !s.connected);
    const fetches = countFetches();
    socket.emit('srv', 1);
    await sleep(300);
    assert.equal(fetches.n, 0);
    const got = once(s, 'srv');
    s.resume();
    assert.deepEqual(await got, [1]);
  });

  test('an upload is finished first', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'dxsocket-pause-'));
    cleanup.unshift(() => rm(dir, { recursive: true, force: true }));
    const { s } = await setup({
      before: () => env.io.handleUpload('file', { dir }, async (_, file) => file.size),
    });
    const size = 3 * 1024 * 1024;
    const upload = s.upload('file', new Blob([new Uint8Array(size)]));
    s.pause();
    assert.equal(await upload, size);
    await waitFor(() => websockets() === 0);
  });

  test('longer than sessionTimeout: an explicit loss, a new session', async () => {
    const { s, socket } = await setup({ server: { sessionTimeout: 150 } });
    const ended = once(socket, 'disconnect');
    s.pause();
    assert.deepEqual(await ended, ['session timeout']);
    s.resume();
    await once(s, 'connect');
    assert.equal(s.recovered, false);
    assert.ok(s.lostReason);
  });

  test('resume() at once, connect() after disconnect() and repeated calls', async () => {
    const { s, events } = await setup();
    s.pause();
    s.resume();
    s.resume();
    await sleep(50);
    assert.equal(s.connected, true, 'nothing has happened');
    s.pause();
    s.pause();
    await waitFor(() => !s.connected);
    s.disconnect();
    s.connect();
    await once(s, 'connect');
    await sleep(50);
    assert.equal(s.connected, true, 'a new session is not paused');
    assert.deepEqual(events, ['connect:false', 'disconnect:paused', 'connect:false']);
  });
});
