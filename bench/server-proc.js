// Benchmark server in its own process, so its CPU and memory are measured apart from clients.
//   node --expose-gc server-proc.js <lib>

import { serve, startServer, now } from './libs.js';

const lib = /** @type {import('./libs.js').Lib} */ (process.argv[2]);
const srv = await startServer(lib);
let received = 0;
let cpu0 = process.cpuUsage();

srv.onConnection((socket) => {
  srv.on(socket, 'c', () => received++);
  srv.handle(socket, 'echo', (x) => x);
  srv.handle(socket, 'sync', () => received);
  // server → client stream: `n` events in windows, each window confirmed by a client reply
  srv.handle(socket, 'blast', async (n, window, payload) => {
    for (let i = 0; i < n; i += window) {
      for (let k = i; k < Math.min(n, i + window); k++) socket.emit('d', k, payload);
      await srv.request(socket, 'sync');
    }
    return n;
  });
});

const gc = () => {
  globalThis.gc?.();
  globalThis.gc?.();
};

serve({
  mem() {
    gc();
    return process.memoryUsage();
  },
  cpuStart() {
    cpu0 = process.cpuUsage();
  },
  cpuEnd() {
    const d = process.cpuUsage(cpu0);
    if (process.env.BENCH_CPU_SPLIT) console.error(`user ${d.user / 1000} ms, system ${d.system / 1000} ms`);
    return (d.user + d.system) / 1000;
  },
  count: () => srv.count(),
  resetReceived() {
    received = 0;
  },
  broadcast({ n, payload }) {
    const start = now();
    for (let i = 0; i < n; i++) srv.broadcast('b', i, payload);
    return { start, emitMs: now() - start };
  },
  async close() {
    await srv.close();
    setImmediate(() => process.exit(0));
  },
});

process.send({ ready: true, port: srv.port });
