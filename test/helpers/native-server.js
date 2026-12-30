// A server for the tests of clients in other languages: the real one, behind the proxy that breaks
// connections. Run it as a process: the first line of the output is the port, commands come to stdin,
// one in a line (see `commands`). It ends together with its stdin.

import { createServer } from 'node:http';
import { RemoteError, Server } from '../../src/server/index.js';
import { startProxy } from './proxy.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const server = createServer();
const io = new Server(server, {
  pingInterval: 200,
  pingTimeout: 200,
  sessionTimeout: 5000,
  ackDelay: 5,
  onError: () => {},
});

let sessions = 0;
let refusals = 0;
/** How many times `double` was called with each number */
const calls = new Map();

io.use((socket, next) => {
  const { auth } = socket.handshake;
  if (auth.banned) return next(new Error('banned'));
  if (auth.busy && refusals++ < 2)
    return next(Object.assign(new Error('busy'), { retryAfter: 100 }));
  next();
});
io.on('connection', () => sessions++);

io.handle('double', async (socket, { n }) => {
  calls.set(n, (calls.get(n) || 0) + 1);
  if (n % 7 == 0) await sleep(Math.random() * 30);
  return { n: n * 2, name: socket.handshake.auth.name };
});
io.handle('fail', () => {
  throw new RemoteError('not today');
});
io.handle('silent', () => new Promise(() => {}));
io.handle('stats', () => ({
  sessions,
  repeated: [...calls.values()].filter((count) => count > 1).length,
}));
io.handle('stream', async (socket, { count, size }) => {
  for (let n = 0; n < count; n++) {
    socket.emit('srv', n, n % 25 == 0 ? 'ж'.repeat(size) : '');
    if (n % 10 == 0) await sleep(15);
  }
});
io.handle('ask', async (socket) => {
  try {
    await socket.request('something');
  } catch (error) {
    return error.code;
  }
});

await new Promise((r) => server.listen(0, '127.0.0.1', () => r()));
const proxy = await startProxy(/** @type {any} */ (server.address()).port);

const stall = () => proxy.stall(10_000);
let chaos;
const commands = {
  kill: () => proxy.kill(),
  stall,
  'chaos on': () => {
    chaos = setInterval(() => (Math.random() < 0.7 ? proxy.kill() : stall()), 70);
  },
  'chaos off': () => clearInterval(chaos),
  /** 100 KB/s */
  slow: () => proxy.throttle(100_000),
  /** Ends all sessions for good */
  forget: () => io.sockets.sockets.forEach((socket) => socket.disconnect(true)),
  /** Prints how many clients have a connection */
  websockets: () => {
    const all = [...io.sockets.sockets.values()];
    console.log(all.filter((socket) => socket.connected).length);
  },
};
process.stdin.setEncoding('utf8').on('data', (text) => {
  for (const line of String(text).split(/\r?\n/)) commands[line]?.();
});
process.stdin.on('end', () => process.exit());
console.log(proxy.port);
