// Long randomized chaos run (not part of `npm test`): many clients, rooms, broadcasts, RPC in
// both directions, all three client flavours (WebSocket + HTTP, flaky WebSocket falling back to
// long polling, WebSocket-only like a native client), while a proxy randomly kills, stalls and
// refuses connections. Every stream is checked for exactly-once, in-order delivery as it runs.
//
//   node test/soak.js [--duration 120] [--clients 30] [--tick 20]
//   npm run soak -- --duration 600
//
// Exits with code 1 on any violation.

import { parseArgs } from 'node:util';
import { io } from '../src/client/index.js';
import { sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

const { values: args } = parseArgs({
  options: {
    duration: { type: 'string', default: '120' },
    clients: { type: 'string', default: '30' },
    tick: { type: 'string', default: '20' },
  },
});
const DURATION = Number(args.duration) * 1000;
const N = Number(args.clients);
const TICK = Number(args.tick);
const ROOMS = 4;

/** A WebSocket that fails to open half of the time. */
class FlakyWebSocket extends WebSocket {
  constructor(url, protocol) {
    if (Math.random() < 0.5) throw new Error('blocked');
    super(url, protocol);
  }
}

const violations = [];
function violation(msg) {
  violations.push(msg);
  if (violations.length <= 20) console.error(`VIOLATION: ${msg}`);
}

const realFetch = globalThis.fetch;
let httpRequests = 0;
globalThis.fetch = (...a) => {
  httpRequests++;
  return realFetch(...a);
};

const env = await startServer({
  ackDelay: 20,
  pingInterval: 300,
  pingTimeout: 300,
  sessionTimeout: 10 * 60 * 1000,
  maxBufferedMessages: 1e6,
  maxBufferedBytes: 512 * 1024 * 1024,
});
const proxy = await startProxy(env.port);

// ------------------------------------------------------------------ server side

/** per client index */
const srv = Array.from({ length: N }, () => ({
  sessions: 0,
  /** @type {import('../src/server/socket.js').Socket | null} */
  socket: null,
  expectC: 0,
  sentP: 0,
}));
let sentB = 0;
const sentR = new Array(ROOMS).fill(0);
let serverRequests = 0;
let serverRequestsDone = 0;

env.io.handle('double', (socket, n) => n * 2);
env.io.on('connection', (socket) => {
  const i = socket.handshake.auth.i;
  const st = srv[i];
  st.sessions++;
  if (st.sessions > 1) violation(`client ${i}: session #${st.sessions}`);
  st.socket = socket;
  socket.join(`r${i % ROOMS}`);
  socket.on('c', (n) => {
    if (n !== st.expectC) violation(`server ← client ${i}: got ${n}, expected ${st.expectC}`);
    st.expectC = n + 1;
  });
});

// ------------------------------------------------------------------ clients

const clients = Array.from({ length: N }, (_, i) => {
  const flavour = ['ws+http', 'flaky', 'ws-only'][i % 3];
  const s = io(`http://127.0.0.1:${proxy.port}`, {
    auth: { i },
    reconnectionDelay: 50,
    reconnectionDelayMax: 500,
    probeTimeout: 200,
    ackDelay: 20,
    pollAfter: 2,
    http: flavour !== 'ws-only',
    ...(flavour === 'flaky' ? { WebSocket: FlakyWebSocket } : {}),
  });
  const c = {
    i, s, flavour,
    sentC: 0, expectP: 0, expectB: 0, expectR: 0,
    connects: 0, notRecovered: 0,
    requests: 0, requestsDone: 0,
  };
  s.on('connect', () => {
    c.connects++;
    if (c.connects > 1 && !s.recovered) {
      c.notRecovered++;
      violation(`client ${i}: reconnect did not recover the session`);
    }
  });
  const check = (name, key) => (n) => {
    if (n !== c[key]) violation(`client ${i} ← ${name}: got ${n}, expected ${c[key]}`);
    c[key] = n + 1;
  };
  s.on('p', check('p', 'expectP'));
  s.on('b', check('b', 'expectB'));
  s.on('r', check('r', 'expectR'));
  s.handle('echo', (x) => x);
  return c;
});

await Promise.all(clients.map((c) => new Promise((r) => c.s.once('connect', r))));
console.log(`${N} clients connected; running for ${DURATION / 1000} s`);

// ------------------------------------------------------------------ traffic and chaos

let running = true;
const start = Date.now();
let failures = 0;

const traffic = (async () => {
  while (running) {
    await sleep(TICK);
    // server → everyone, → one room, → a few single sockets, sometimes a request
    env.io.emit('b', sentB++);
    const room = Math.floor(Math.random() * ROOMS);
    env.io.to(`r${room}`).emit('r', sentR[room]++);
    for (let k = 0; k < 3; k++) {
      const st = srv[Math.floor(Math.random() * N)];
      // some are large enough to be sent in fragments
      const size = Math.random() * (Math.random() < 0.05 ? 100000 : 200);
      st.socket?.emit('p', st.sentP++, 'x'.repeat(Math.floor(size)));
    }
    if (Math.random() < 0.3) {
      const st = srv[Math.floor(Math.random() * N)];
      if (st.socket) {
        const x = Math.random();
        serverRequests++;
        st.socket.request('echo', x).then((v) => {
          if (v !== x) violation('server request: wrong reply');
          serverRequestsDone++;
        }, (err) => violation(`server request failed: ${err.message}`));
      }
    }
    // clients → server
    for (const c of clients) {
      if (Math.random() < 0.5) c.s.emit('c', c.sentC++);
      if (Math.random() < 0.05) {
        const n = c.requests++;
        c.s.request('double', n).then((v) => {
          if (v !== n * 2) violation(`client ${c.i}: wrong reply`);
          c.requestsDone++;
        }, (err) => violation(`client ${c.i}: request failed: ${err.message}`));
      }
    }
  }
})();

let chaosOn = true;
const chaos = (async () => {
  while (chaosOn) {
    await sleep(100 + Math.random() * 300);
    if (!chaosOn) break;
    failures++;
    const r = Math.random();
    if (r < 0.45) proxy.kill(0.1 + Math.random() * 0.4);
    else if (r < 0.75) proxy.stall(200 + Math.random() * 2000, 0.2);
    else if (r < 0.9) {
      for (const c of clients) {
        if (Math.random() < 0.2) c.s.probe();
        if (Math.random() < 0.2) {
          c.s.pause();
          setTimeout(() => c.s.resume(), Math.random() * 1000);
        }
      }
    } else {
      // everyone offline for a while
      proxy.refuse(true);
      proxy.kill();
      await sleep(300 + Math.random() * 1500);
      proxy.refuse(false);
    }
  }
})();

const stats = setInterval(() => {
  const t = ((Date.now() - start) / 1000).toFixed(0);
  const connected = clients.filter((c) => c.s.connected).length;
  const reconnects = clients.reduce((a, c) => a + c.connects - 1, 0);
  globalThis.gc?.(); // run with --expose-gc to see the live heap
  const { rss, heapUsed } = process.memoryUsage();
  const mb = `${(rss / 1048576).toFixed(0)} MB, heap ${(heapUsed / 1048576).toFixed(0)}`;
  console.log(`${t}s  connected ${connected}/${N}  broadcasts ${sentB}  failures ${failures}  ` +
    `reconnects ${reconnects}  http ${httpRequests}  rss ${mb} MB  violations ${violations.length}`);
}, 5000);

await sleep(DURATION);
running = false;
await traffic;
chaosOn = false;
await chaos;
proxy.refuse(false);
clearInterval(stats);

// ------------------------------------------------------------------ drain and verify

const drained = () => clients.every((c) => {
  const st = srv[c.i];
  return c.s.connected && st.expectC === c.sentC && c.expectP === st.sentP && c.expectB === sentB &&
    c.expectR === sentR[c.i % ROOMS] && c.requestsDone === c.requests;
}) && serverRequestsDone === serverRequests;

const deadline = Date.now() + 30000;
while (!drained() && Date.now() < deadline) await sleep(50);
if (!drained()) {
  violation('not drained within 30 s');
  for (const c of clients) {
    const st = srv[c.i];
    console.error(`  client ${c.i} (${c.flavour}): connected=${c.s.connected} transport=${c.s.transport} ` +
      `c ${st.expectC}/${c.sentC} p ${c.expectP}/${st.sentP} b ${c.expectB}/${sentB} ` +
      `r ${c.expectR}/${sentR[c.i % ROOMS]} req ${c.requestsDone}/${c.requests}`);
  }
}

let delivered = sentB * N;
for (const c of clients) delivered += c.sentC + srv[c.i].sentP + c.requests * 2;
for (let r = 0; r < ROOMS; r++) delivered += sentR[r] * clients.filter((c) => c.i % ROOMS === r).length;
delivered += serverRequests * 2;
const reconnects = clients.reduce((a, c) => a + c.connects - 1, 0);

// every session must end and leave nothing behind
for (const c of clients) c.s.disconnect();
const t0 = Date.now();
while ((env.io.sockets.sockets.size > 0 || env.io.sockets._rooms.size > 0) && Date.now() - t0 < 5000) {
  await sleep(20);
}
if (env.io.sockets.sockets.size > 0) violation(`${env.io.sockets.sockets.size} server sockets left`);
if (env.io.sockets._rooms.size > 0) violation(`${env.io.sockets._rooms.size} rooms left`);
if (env.errors.length) violation(`server errors: ${env.errors.map((e) => e.message).join('; ')}`);

globalThis.fetch = realFetch;
await proxy.close();
await env.close();

console.log(`\n${((Date.now() - start) / 1000).toFixed(0)} s, ${N} clients: ${delivered} messages delivered, ` +
  `${failures} injected failures, ${reconnects} reconnects, ${httpRequests} HTTP requests`);
if (violations.length) {
  console.error(`FAILED: ${violations.length} violations`);
  process.exit(1);
}
console.log('OK: every message exactly once, in order; one session per client');
