// Exactly-once, in-order delivery under random connection failures (PROTOCOL.md §6).

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { io } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

const N_EVENTS = 1500;
const N_REQUESTS = 300;
/** Every 25th event is large: sent in fragments to the client, often cut in the middle. */
const pad = (n) => (n % 25 === 0 ? 'ж'.repeat(40000) : '');

/** A WebSocket that fails to open half of the time (flaky proxy / network). */
class FlakyWebSocket extends WebSocket {
  constructor(url, protocol) {
    if (Math.random() < 0.5) throw new Error('blocked');
    super(url, protocol);
  }
}

test('chaos: random kills and stalls during bidirectional streams', { timeout: 60000 }, () =>
  runChaos({ flakyWs: false }));

test('chaos: flaky WebSocket, traffic mixed with HTTP and long polling', { timeout: 60000 }, () =>
  runChaos({ flakyWs: true }));

async function runChaos({ flakyWs }) {
  const env = await startServer({ ackDelay: 5, pingInterval: 150, pingTimeout: 150 });
  const proxy = await startProxy(env.port);
  const realFetch = globalThis.fetch;
  let httpRequests = 0;
  globalThis.fetch = (...args) => {
    httpRequests++;
    return realFetch(...args);
  };

  const serverGot = [];
  let connections = 0;
  /** @type {import('../src/server/socket.js').Socket} */
  let serverSocket;
  env.io.handle('double', async (socket, n) => {
    if (n % 7 === 0) await sleep(Math.random() * 30);
    return n * 2;
  });
  env.io.on('connection', (socket) => {
    connections++;
    serverSocket = socket;
    socket.on('c', (n, p) => serverGot.push(p === pad(n) ? n : `bad payload of ${n}`));
  });

  const s = io(`http://127.0.0.1:${proxy.port}`, {
    reconnectionDelay: 10,
    reconnectionDelayMax: 40,
    probeTimeout: 100,
    ackDelay: 5,
    pollAfter: 2,
    ...(flakyWs ? { WebSocket: FlakyWebSocket } : {}),
  });
  const clientGot = [];
  s.on('srv', (n, p) => clientGot.push(p === pad(n) ? n : `bad payload of ${n}`));
  let reconnects = 0;
  let notRecovered = 0;
  s.on('connect', () => {
    reconnects++;
    if (reconnects > 1 && !s.recovered) notRecovered++;
  });
  await new Promise((r) => s.once('connect', r));

  let chaosOn = true;
  try {
    let failures = 0;
    const chaos = (async () => {
      while (chaosOn) {
        await sleep(20 + Math.random() * 60);
        if (!chaosOn) break;
        failures++;
        const r = Math.random();
        if (r < 0.6) proxy.kill();
        else if (r < 0.85) proxy.stall(100 + Math.random() * 300);
        else s.probe();
      }
    })();

    // client → server events and requests, server → client events, all interleaved
    const replies = [];
    const clientSend = (async () => {
      for (let i = 0; i < N_EVENTS; i++) {
        s.emit('c', i, pad(i));
        if (i % 5 === 0 && replies.length < N_REQUESTS) {
          const n = replies.length;
          replies.push(s.request('double', n).then((v) => [n, v]));
        }
        if (i % 10 === 0) await sleep(15);
      }
    })();
    const serverSend = (async () => {
      for (let i = 0; i < N_EVENTS; i++) {
        serverSocket.emit('srv', i, pad(i));
        if (i % 10 === 0) await sleep(15);
      }
    })();

    await Promise.all([clientSend, serverSend]);
    const results = await Promise.all(replies);
    const deadline = Date.now() + 20000;
    while ((serverGot.length < N_EVENTS || clientGot.length < N_EVENTS) && Date.now() < deadline) {
      await sleep(20);
    }
    chaosOn = false;
    await chaos;

    const seq = (n) => Array.from({ length: n }, (_, i) => i);
    assert.deepEqual(serverGot, seq(N_EVENTS), 'server received every client event once, in order');
    assert.deepEqual(clientGot, seq(N_EVENTS), 'client received every server event once, in order');
    assert.equal(results.length, N_REQUESTS);
    for (const [n, v] of results) assert.equal(v, n * 2);
    assert.equal(connections, 1, 'one session for the whole run');
    assert.equal(notRecovered, 0, 'every reconnect resumed the session');
    assert.ok(failures > 10, `chaos actually happened (${failures} failures)`);
    assert.ok(reconnects > 5, `client reconnected (${reconnects} connects)`);
    if (flakyWs) assert.ok(httpRequests > 10, `HTTP was used (${httpRequests} requests)`);

  } finally {
    chaosOn = false;
    globalThis.fetch = realFetch;
    s.disconnect();
    await proxy.close();
    await new Promise((r) => env.io.close(() => r()));
  }
}
