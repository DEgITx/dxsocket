// socket.io and dxsocket on the same HTTP server (a migration runs both side by side), attached in
// either order: polling and WebSocket socket.io clients, a dxsocket client and plain HTTP requests
// all keep working, also after destroyUpgradeTimeout.
//   npm run coexist

import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { Server as SioServer } from 'socket.io';
import { io as sioClient } from 'socket.io-client';
import { Server } from '../src/server/index.js';
import { io } from '../src/client/index.js';

for (const order of ['socket.io first', 'dxsocket first']) {
  const http = createServer((req, res) => res.end('app'));
  const [sio, dx] = order === 'socket.io first'
    ? [new SioServer(http), new Server(http)]
    : [null, new Server(http)];
  const sioServer = sio ?? new SioServer(http);
  sioServer.on('connection', (s) => s.on('echo', (x, cb) => cb(x)));
  dx.handle('echo', (s, x) => x);
  await new Promise((r) => http.listen(0, '127.0.0.1', r));
  const url = `http://127.0.0.1:${http.address().port}`;
  const polling = sioClient(url, { forceNew: true });
  const ws = sioClient(url, { forceNew: true, transports: ['websocket'] });
  const dxc = io(url);
  const round = (n) => Promise.all([polling.emitWithAck('echo', n), ws.emitWithAck('echo', n + 1), dxc.request('echo', n + 2)]);
  assert.deepEqual(await round(1), [1, 2, 3]);
  await new Promise((r) => setTimeout(r, 1500));
  assert.deepEqual(await round(4), [4, 5, 6]);
  assert.equal(polling.io.engine.transport.name, 'websocket', 'socket.io upgraded from polling');
  assert.equal(dxc.transport, 'websocket');
  assert.equal(await (await fetch(`${url}/other`)).text(), 'app');
  polling.close();
  ws.close();
  dxc.disconnect();
  sioServer.close();
  await new Promise((r) => dx.close(() => r()));
  console.log(`${order}: ok`);
}
