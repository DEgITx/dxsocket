// Benchmark clients in their own process.
//   node client-proc.js <lib> <port>

import { connect, serve, now } from './libs.js';

const lib = /** @type {import('./libs.js').Lib} */ (process.argv[2]);
const port = Number(process.argv[3]);
/** @type {import('./libs.js').BenchClient[]} */
const clients = [];
/** broadcast messages received, per client */
let got = [];
let expect = 0;
let onAll = null;
let complete = 0;
let doneAt = 0;

function track(c, idx) {
  c.on('b', () => {
    if (++got[idx] === expect) {
      complete++;
      if (complete === clients.length) {
        doneAt = now();
        onAll?.(doneAt);
      }
    }
  });
}

serve({
  async connect({ n, concurrency = 50 }) {
    const start = clients.length;
    for (let i = 0; i < n; i += concurrency) {
      const batch = await Promise.all(
        Array.from({ length: Math.min(concurrency, n - i) }, () => connect(lib, port)),
      );
      clients.push(...batch);
    }
    got = new Array(clients.length).fill(0);
    for (let i = start; i < clients.length; i++) {
      clients[i].handle('sync', () => 1);
      track(clients[i], i);
    }
    return clients.length;
  },

  /** Sequential request/reply round trips on one connection. */
  async latency({ n, payload }) {
    const c = clients[0];
    for (let i = 0; i < 200; i++) await c.request('echo', payload); // warm-up
    const times = new Float64Array(n);
    const t0 = now();
    for (let i = 0; i < n; i++) {
      const t = now();
      await c.request('echo', payload);
      times[i] = now() - t;
    }
    const total = now() - t0;
    times.sort();
    const q = (p) => times[Math.min(n - 1, Math.floor(n * p))];
    return { total, p50: q(0.5), p99: q(0.99), max: times[n - 1] };
  },

  /** Client → server events, `window` at a time, each window closed by a request (barrier). */
  async c2s({ n, window, payload }) {
    const c = clients[0];
    const t0 = now();
    for (let i = 0; i < n; i += window) {
      for (let k = i; k < Math.min(n, i + window); k++) c.emit('c', k, payload);
      await c.request('sync');
    }
    return now() - t0;
  },

  /** Server → client events, `window` at a time. */
  async s2c({ n, window, payload }) {
    const c = clients[0];
    let count = 0;
    c.on('d', () => count++);
    const t0 = now();
    await c.request('blast', n, window, payload);
    const ms = now() - t0;
    if (count !== n) throw new Error(`received ${count} of ${n}`);
    return ms;
  },

  /** Resolves (with the time) once every client has received `m` broadcasts. */
  expect({ m }) {
    expect = m;
    complete = 0;
    doneAt = 0;
    onAll = null;
    got.fill(0);
    return { armed: true };
  },
  waitAll() {
    if (doneAt) return doneAt;
    return new Promise((r) => (onAll = r));
  },

  close() {
    for (const c of clients) c.close();
    setTimeout(() => process.exit(0), 200);
  },
});

process.send({ ready: true });
