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

test('chaos: an application that goes to the background and comes back all the time', { timeout: 60000 }, () =>
  runChaos({ flakyWs: false, pauses: true }));

async function runChaos({ flakyWs, pauses = false }) {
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
        if (pauses && r < 0.6) {
          s.pause();
          await sleep(Math.random() * 60);
          s.resume();
        } else if (r < 0.6) proxy.kill();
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

for (const pollTimeout of [Infinity, 20]) test(`chaos: slow requests while the WebSocket never opens, ${pollTimeout === 20 ? 'with' : 'without'} long polling`, { timeout: 60000 }, async () => {
  const env = await startServer({ ackDelay: 5 });
  const proxy = await startProxy(env.port);
  const calls = new Map();
  env.io.handle('slow', async (socket, n) => {
    calls.set(n, (calls.get(n) ?? 0) + 1);
    await sleep(n % 3 === 0 ? 0 : Math.random() * 250);
    return n * 2;
  });
  const got = [];
  env.io.on('connection', (socket) => socket.on('c', (n) => {
    got.push(n);
    socket.emit('push', n); // carried by whichever response comes first
  }));
  const s = io(`http://127.0.0.1:${proxy.port}`, {
    // stuck in the handshake; without long polling only the answers themselves are awaited
    WebSocket: /** @type {any} */ (class { readyState = 0; send() {} close() {} }),
    pollTimeout,
    httpWait: 100,
  });
  const pushed = [];
  s.on('push', (n) => pushed.push(n));
  let on = true;
  let kills = 0;
  const chaos = (async () => {
    while (on) {
      await sleep(30 + Math.random() * 90);
      proxy.kill();
      kills++;
    }
  })();
  try {
    const N = 300;
    const replies = [];
    for (let n = 0; n < N; n++) {
      replies.push(s.request('slow', n));
      s.emit('c', n);
      if (n % 4 === 0) await sleep(20);
    }
    const seq = Array.from({ length: N }, (_, i) => i);
    assert.deepEqual(await Promise.all(replies), seq.map((n) => n * 2));
    assert.deepEqual([...calls.keys()], seq, 'accepted in order');
    assert.ok([...calls.values()].every((c) => c === 1), 'executed once');
    for (const t0 = Date.now(); pushed.length < N && Date.now() - t0 < 5000;) await sleep(20);
    assert.deepEqual(got, seq);
    assert.deepEqual(pushed, seq);
    assert.ok(kills > 5, `${kills} kills`);
    assert.equal(env.io.sockets.sockets.size, 1);
  } finally {
    on = false;
    await chaos;
    s.disconnect();
    await proxy.close();
    await env.close();
  }
});

test('chaos: temporary refusals, session losses and late HTTP responses: nothing runs twice', { timeout: 60000 }, async () => {
  const env = await startServer({ ackDelay: 30 });
  const proxy = await startProxy(env.port);
  env.io.use((socket, next) => next(Math.random() < 0.4
    ? Object.assign(new Error('busy'), { retryAfter: Math.random() * 100 }) : undefined));
  const calls = new Map();
  const order = [];
  env.io.handle('r', async (socket, n) => {
    calls.set(n, (calls.get(n) ?? 0) + 1);
    order.push(n);
    await sleep(Math.random() * 30);
    return n;
  });
  const realFetch = globalThis.fetch;
  globalThis.fetch = async (...a) => {
    const res = await realFetch(...a);
    await sleep(Math.random() * 120);
    return res;
  };
  const s = io(`http://127.0.0.1:${proxy.port}`, { reconnectionDelay: 10, reconnectionDelayMax: 40, pollAfter: 2 });
  let on = true;
  let losses = 0;
  const chaos = (async () => {
    while (on) {
      await sleep(60 + Math.random() * 120);
      if (Math.random() < 0.6) {
        proxy.kill();
        continue;
      }
      for (const x of [...env.io.sockets.sockets.values()]) {
        const { ws } = x._session;
        x._session.terminate(null, 'session timeout', 'expired');
        ws?.terminate();
        losses++;
      }
    }
  })();
  try {
    const N = 600;
    const results = [];
    for (let n = 0; n < N; n++) {
      results.push(s.request('r', n).then((v) => assert.equal(v, n), (err) => {
        assert.equal(err.name, 'SessionLostError');
        return 'lost';
      }));
      if (n % 3 === 0) await sleep(20);
    }
    on = false;
    await chaos;
    const lost = (await Promise.all(results)).filter((r) => r === 'lost').length;
    assert.ok([...calls.values()].every((c) => c === 1), 'executed at most once');
    assert.ok(order.every((n, i) => i === 0 || n > order[i - 1]), 'in order');
    assert.ok(calls.size >= N - lost, 'every answer comes from a call');
    assert.ok(losses > 3, `${losses} losses`);
  } finally {
    on = false;
    globalThis.fetch = realFetch;
    await chaos;
    s.disconnect();
    await proxy.close();
    await env.close();
  }
});

test('chaos: middlewares that refuse temporarily or hang', { timeout: 60000 }, async () => {
  const env = await startServer({ ackDelay: 5, middlewareTimeout: 60 });
  const proxy = await startProxy(env.port);
  const seen = { refused: 0, hung: 0 };
  env.io.use((socket, next) => {
    socket.join('all');
    const r = Math.random();
    if (r < 0.35) {
      seen.refused++;
      setTimeout(next, Math.random() * 20, Object.assign(new Error('busy'), { retryAfter: Math.random() * 60 }));
    } else if (r < 0.55) seen.hung++;
    else setTimeout(next, Math.random() * 20);
  });
  const runs = new Map();
  env.io.handle('r', (socket, id) => {
    runs.set(id, (runs.get(id) ?? 0) + 1);
    return id;
  });
  const got = new Map();
  env.io.on('connection', (socket) => socket.on('e', (c, n) => got.set(c, [...(got.get(c) ?? []), n])));
  const N = 40;
  const clients = [];
  let on = true;
  const chaos = (async () => {
    while (on) {
      await sleep(40 + Math.random() * 120);
      proxy.kill();
      for (const s of clients) if (Math.random() < 0.3) s.probe();
    }
  })();
  try {
    await Promise.all(Array.from({ length: N }, async (_, c) => {
      const s = io(`http://127.0.0.1:${proxy.port}`, {
        reconnectionDelay: 10, reconnectionDelayMax: 40, http: c % 4 !== 0, pollTimeout: 100,
      });
      clients.push(s);
      for (let n = 0; n < 10; n++) {
        s.emit('e', c, n);
        assert.equal(await s.request('r', `${c}/${n}`), `${c}/${n}`);
      }
    }));
    for (let c = 0; c < N; c++) assert.deepEqual(got.get(c), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    assert.equal(runs.size, N * 10);
    assert.ok([...runs.values()].every((r) => r === 1), 'executed once');
    assert.ok(seen.refused > 0 && seen.hung > 0, JSON.stringify(seen));
    assert.equal(env.io.sockets.sockets.size, N);
    await sleep(150); // the middlewares still running for abandoned transports
    assert.equal(env.io.sockets.rooms.get('all').size, N);
  } finally {
    on = false;
    await chaos;
    for (const s of clients) s.disconnect();
    await proxy.close();
    await env.close();
  }
});
