// dxsocket vs socket.io. Server and clients run in separate processes; server CPU and memory
// are measured in the server process.
//
//   npm install && npm run bench -- [--libs dxsocket,socket.io] [--sockets 1000] [--procs 4]
//
// Scenarios (each with a fresh server):
//   latency    sequential request/reply round trips on one connection (p50/p99)
//   c2s        client → server events on one connection, windows closed by a request
//   s2c        server → client events on one connection, windows closed by a request
//   memory     server heap and RSS per idle connected client
//   broadcast  io.emit to every connected client; time until the last client has all messages

import { fork } from 'node:child_process';
import { parseArgs } from 'node:util';
import { fileURLToPath } from 'node:url';
import { ipc } from './libs.js';

const { values: args } = parseArgs({
  options: {
    libs: { type: 'string', default: 'dxsocket,socket.io,socket.io-recovery' },
    sockets: { type: 'string', default: '1000' },
    procs: { type: 'string', default: '4' },
    only: { type: 'string', default: 'latency,c2s,s2c,memory,broadcast' },
    rounds: { type: 'string', default: '3' },
    prof: { type: 'string' }, // directory for server CPU profiles (--cpu-prof)
  },
});
const LIBS = args.libs.split(',');
const SOCKETS = Number(args.sockets);
const PROCS = Number(args.procs);
const ONLY = new Set(args.only.split(','));
const ROUNDS = Number(args.rounds);

const SMALL = { id: 12345, user: 'alice', text: 'hello, world', ts: 1733580000000 };
const KB = { id: 1, text: 'x'.repeat(1024) };

const here = (f) => fileURLToPath(new URL(f, import.meta.url));

/** @returns {Promise<{ call: ReturnType<typeof ipc>, port?: number, proc: any }>} */
function spawn(file, argv, execArgv = []) {
  const proc = fork(here(file), argv, { execArgv, stdio: ['ignore', 'inherit', 'inherit', 'ipc'] });
  return new Promise((resolve, reject) => {
    proc.once('error', reject);
    proc.once('exit', (code) => reject(new Error(`${file} exited with ${code}`)));
    proc.once('message', (m) => resolve({ call: ipc(proc), port: m.port, proc }));
  });
}

async function withServer(lib, fn) {
  const prof = args.prof ? ['--cpu-prof', `--cpu-prof-dir=${args.prof}`] : [];
  const server = await spawn('server-proc.js', [lib], ['--expose-gc', ...prof]);
  const procs = [];
  const clients = async (n) => {
    const cprof = process.env.BENCH_PROF_CLIENT ? ['--cpu-prof', `--cpu-prof-dir=${process.env.BENCH_PROF_CLIENT}`] : [];
    const p = await spawn('client-proc.js', [lib, String(server.port)], cprof);
    procs.push(p);
    return p;
  };
  try {
    return await fn(server, clients);
  } finally {
    for (const p of procs) {
      p.proc.removeAllListeners('exit');
      p.call('close').catch(() => {});
    }
    server.proc.removeAllListeners('exit');
    await server.call('close').catch(() => {});
  }
}

const best = (xs, pick) => xs.reduce((a, b) => (pick(b) < pick(a) ? b : a));

const scenarios = {
  async latency(lib) {
    const runs = [];
    for (let r = 0; r < ROUNDS; r++) {
      runs.push(await withServer(lib, async (server, clients) => {
        const c = await clients();
        await c.call('connect', { n: 1 });
        return c.call('latency', { n: 10000, payload: SMALL });
      }));
    }
    const b = best(runs, (x) => x.p50);
    return {
      'rtt p50': `${(b.p50 * 1000).toFixed(0)} µs`,
      'rtt p99': `${(b.p99 * 1000).toFixed(0)} µs`,
      'req/s (sequential)': Math.round(10000 / (b.total / 1000)).toLocaleString('en'),
    };
  },

  async c2s(lib) {
    const out = {};
    for (const [label, payload, n] of [['small', SMALL, 200000], ['1 KB', KB, 100000]]) {
      const runs = [];
      for (let r = 0; r < ROUNDS; r++) {
        runs.push(await withServer(lib, async (server, clients) => {
          const c = await clients();
          await c.call('connect', { n: 1 });
          await c.call('c2s', { n: 2000, window: 1000, payload }); // warm-up
          await server.call('cpuStart');
          const ms = await c.call('c2s', { n, window: 1000, payload });
          const cpu = await server.call('cpuEnd');
          return { ms, cpu };
        }));
      }
      const b = best(runs, (x) => x.ms);
      out[`c→s ${label} msg/s`] = Math.round(n / (b.ms / 1000)).toLocaleString('en');
      out[`c→s ${label} server CPU µs/msg`] = ((b.cpu * 1000) / n).toFixed(2);
    }
    return out;
  },

  async s2c(lib) {
    const out = {};
    for (const [label, payload, n] of [['small', SMALL, 200000], ['1 KB', KB, 100000]]) {
      const runs = [];
      for (let r = 0; r < ROUNDS; r++) {
        runs.push(await withServer(lib, async (server, clients) => {
          const c = await clients();
          await c.call('connect', { n: 1 });
          await c.call('s2c', { n: 2000, window: 1000, payload }); // warm-up
          await server.call('cpuStart');
          const ms = await c.call('s2c', { n, window: 1000, payload });
          const cpu = await server.call('cpuEnd');
          return { ms, cpu };
        }));
      }
      const b = best(runs, (x) => x.ms);
      out[`s→c ${label} msg/s`] = Math.round(n / (b.ms / 1000)).toLocaleString('en');
      out[`s→c ${label} server CPU µs/msg`] = ((b.cpu * 1000) / n).toFixed(2);
    }
    return out;
  },

  async memory(lib) {
    return withServer(lib, async (server, clients) => {
      const procs = await Promise.all(Array.from({ length: PROCS }, () => clients()));
      const before = await server.call('mem');
      await Promise.all(procs.map((p) => p.call('connect', { n: Math.ceil(SOCKETS / PROCS) })));
      const n = await server.call('count');
      await new Promise((r) => setTimeout(r, 1000));
      const after = await server.call('mem');
      return {
        [`heap per idle client (${n})`]: `${((after.heapUsed - before.heapUsed) / n / 1024).toFixed(1)} KB`,
        [`RSS per idle client (${n})`]: `${((after.rss - before.rss) / n / 1024).toFixed(1)} KB`,
      };
    });
  },

  async broadcast(lib) {
    return withServer(lib, async (server, clients) => {
      const procs = await Promise.all(Array.from({ length: PROCS }, () => clients()));
      await Promise.all(procs.map((p) => p.call('connect', { n: Math.ceil(SOCKETS / PROCS) })));
      const n = await server.call('count');
      const out = {};
      for (const [label, payload, m] of [['small', SMALL, 100], ['1 KB', KB, 50]]) {
        const runs = [];
        for (let r = 0; r < ROUNDS; r++) {
          await Promise.all(procs.map((p) => p.call('expect', { m })));
          await server.call('cpuStart');
          const { start, emitMs } = await server.call('broadcast', { n: m, payload });
          const ends = await Promise.all(procs.map((p) => p.call('waitAll')));
          const cpu = await server.call('cpuEnd');
          runs.push({ ms: Math.max(...ends) - start, emitMs, cpu });
          await new Promise((res) => setTimeout(res, 300)); // let acks settle
        }
        const b = best(runs, (x) => x.ms);
        const deliveries = m * n;
        out[`broadcast ${label} ×${m} to ${n}: all delivered`] = `${b.ms.toFixed(0)} ms`;
        out[`broadcast ${label} deliveries/s`] = Math.round(deliveries / (b.ms / 1000)).toLocaleString('en');
        out[`broadcast ${label} server CPU µs/delivery`] = ((b.cpu * 1000) / deliveries).toFixed(2);
      }
      return out;
    });
  },
};

/** @type {Map<string, Record<string, string>>} rows: metric → lib → value */
const table = new Map();
for (const name of Object.keys(scenarios)) {
  if (!ONLY.has(name)) continue;
  for (const lib of LIBS) {
    process.stderr.write(`${name} / ${lib} ...\n`);
    const res = await scenarios[name](lib);
    for (const [metric, value] of Object.entries(res)) {
      if (!table.has(metric)) table.set(metric, {});
      table.get(metric)[lib] = String(value);
    }
  }
}

console.log(`\nNode ${process.version}, ${process.platform}/${process.arch}; best of ${ROUNDS}\n`);
console.log(`| metric | ${LIBS.join(' | ')} |`);
console.log(`|---|${LIBS.map(() => '---:').join('|')}|`);
for (const [metric, row] of table) {
  console.log(`| ${metric} | ${LIBS.map((l) => row[l] ?? '').join(' | ')} |`);
}
