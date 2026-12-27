// Chat example: rooms, RPC with errors, reliable delivery across reconnects.
//   npm run build && node examples/chat/server.js   → http://localhost:3000
// Try it on a phone: lock the screen mid-conversation, unlock — nothing is lost.

import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { Server, RemoteError } from 'dxsocket';

const files = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/dxsocket.mjs': ['../../dist/dxsocket.mjs', 'text/javascript; charset=utf-8'],
};

const http = createServer(async (req, res) => {
  const f = files[req.url ?? '/'];
  if (!f) return res.writeHead(404).end();
  try {
    res.writeHead(200, { 'Content-Type': f[1] }).end(await readFile(new URL(f[0], import.meta.url)));
  } catch {
    res.writeHead(500).end('run "npm run build" first');
  }
});

const io = new Server(http, { sessionTimeout: 5 * 60 * 1000 });
const history = []; // last messages, for clients whose session was lost

io.use((socket, next) => {
  const name = String(socket.handshake.auth?.name ?? '').trim().slice(0, 32);
  if (!name) return next(Object.assign(new Error('a name is required'), { data: { field: 'name' } }));
  socket.data.name = name;
  next();
});

io.handle('history', () => history.slice(-50));

io.handle('say', (socket, text) => {
  text = String(text ?? '').trim();
  if (!text) throw new RemoteError('empty message');
  const msg = { from: socket.data.name, text, at: Date.now() };
  history.push(msg);
  if (history.length > 500) history.shift();
  io.to('chat').emit('message', msg);
  return msg.at;
});

io.on('connection', (socket) => {
  socket.join('chat');
  socket.to('chat').emit('presence', { name: socket.data.name, online: true });
  socket.on('suspend', () => console.log(`${socket.data.name}: away (session kept)`));
  socket.on('resume', () => console.log(`${socket.data.name}: back`));
  socket.on('disconnect', (reason) => {
    console.log(`${socket.data.name}: left (${reason})`);
    io.to('chat').emit('presence', { name: socket.data.name, online: false });
  });
});

http.listen(3000, () => console.log('http://localhost:3000'));
