// Compile-only check of types/*.d.ts (cd bench && npm run typecheck). Not executed.

import { createServer } from 'node:http';
import { Server, RemoteError, type Socket as ServerSocket, type Middleware } from 'dxsocket';
import io, { Socket, SessionLostError, TimeoutError, type ClientOptions } from 'dxsocket/client';

const http = createServer();
const server = new Server(http, { pingInterval: 10000, middlewareTimeout: 5000, cors: { origin: ['https://a.example'], credentials: true } });
const auth: Middleware = async (socket, next) => {
  if (!socket.handshake.auth?.token) return next(Object.assign(new Error('no token'), { data: { code: 401 } }));
  socket.data.user = { id: 1 };
  next();
};
server.use(auth);
server.handle('posts.list', async (socket: ServerSocket, page: number) => {
  if (page < 0) throw new RemoteError('bad page', { page });
  return { page, user: socket.data.user, ip: socket.handshake.address };
});
server.on('connection', (socket) => {
  const id: string = socket.id;
  socket.join(['users', `user:${id}`]);
  socket.on('chat', (text: string) => server.to('users').except(`user:${id}`).emit('chat', text));
  socket.on('suspend', (reason) => console.log(reason.toUpperCase()));
  socket.on('resume', () => {});
  socket.on('disconnect', (reason) => console.log(reason));
  socket.handle('ping', () => 'pong');
  socket.timeout(1000).request<number>('client.version').then((v) => v.toFixed());
  socket.emit('legacy', 1, (reply: unknown) => console.log(reply));
  const t: 'websocket' | 'http' | null = socket.transport;
  void t;
});
server.of('/admin').to('a').to('b').volatile.emit('x', new Uint8Array(2));
void server.fetchSockets().then((list) => list.map((s) => s.rooms.size));
server.handleUpload('photo', {
  dir: '/tmp/uploads',
  maxSize: 1e9,
  owner: (socket) => socket.data.user?.id,
  check: async (socket, { size, meta }) => { if (size > meta.limit) throw new RemoteError('too large'); },
}, async (socket, { path, size }) => ({ path: path.toUpperCase(), size: size.toFixed() }));
server.of('/admin').handleUpload('x', { dir: 'x' }, () => {});
server.close();

const opts: ClientOptions = { auth: async () => ({ token: 'x' }), onDrop: (lost) => lost.map((l) => l.event) };
const s: Socket = io('https://example.com/admin', opts);
const s2 = io({ path: '/rt', http: false });
s.on('connect', () => {
  if (!s.recovered) console.log('state lost:', s.lostReason ?? 'first connect');
});
s.on('connect_error', (err) => console.log(err.message, err.data, err.retryAfter));
s.on('disconnect', (reason) => console.log(reason));
s.handle('client.version', () => 3);
s.timeout(5000).request<{ page: number }>('posts.list', 1)
  .then((r) => r.page)
  .catch((err) => {
    if (err instanceof RemoteError) console.log(err.code, err.data);
    if (err instanceof TimeoutError || err instanceof SessionLostError) console.log(err.name);
  });
s.emit('chat', 'hi').volatile.emit('typing');
s.probe();
s.pause();
s.resume();
const up = s.upload<{ path: string }>('photo', new Blob(['x']), {
  meta: { limit: 5 }, onProgress: (loaded, total) => console.log(loaded / total), signal: new AbortController().signal,
});
console.log(up.id.length);
up.then((r) => r.path.toUpperCase());
void s.upload('photo', new Uint8Array(3), { id: up.id });
const n: number = s.bufferedCount;
void n;
s2.disconnect();
