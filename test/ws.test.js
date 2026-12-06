import { test, describe, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { connect } from 'node:net';
import { randomBytes } from 'node:crypto';
import { WebSocketConnection } from '../src/server/ws/connection.js';
import { acceptUpgrade, checkUpgrade, rejectUpgrade } from '../src/server/ws/handshake.js';
import { SUBPROTOCOL } from '../src/shared/constants.js';

/** Echo server built directly on WebSocketConnection. */
async function echoServer(maxPayload = 1024 * 1024) {
  const closes = [];
  const http = createServer();
  http.on('upgrade', (req, socket, head) => {
    const key = checkUpgrade(req, SUBPROTOCOL);
    if (!key) return rejectUpgrade(socket, 400);
    acceptUpgrade(socket, key, SUBPROTOCOL);
    const ws = new WebSocketConnection(socket, head, { maxPayload }, {
      onMessage: (data, binary) => {
        if (!binary && data.toString() === 'close-me') return ws.close(4321, 'bye');
        ws.send(binary, [data], data.length);
      },
      onClose: (code, reason) => closes.push({ code, reason }),
    });
  });
  await new Promise((r) => http.listen(0, '127.0.0.1', r));
  return { http, port: http.address().port, closes };
}

function frame(opcode, payload, { fin = true, mask = true, rsv = 0 } = {}) {
  payload = Buffer.from(payload);
  const len = payload.length;
  const head = [((fin ? 0x80 : 0) | rsv | opcode)];
  if (len < 126) head.push((mask ? 0x80 : 0) | len);
  else if (len < 65536) head.push((mask ? 0x80 : 0) | 126, len >> 8, len & 255);
  else {
    head.push((mask ? 0x80 : 0) | 127, 0, 0, 0, 0);
    head.push((len >>> 24) & 255, (len >>> 16) & 255, (len >>> 8) & 255, len & 255);
  }
  if (!mask) return Buffer.concat([Buffer.from(head), payload]);
  const key = randomBytes(4);
  const masked = Buffer.from(payload);
  for (let i = 0; i < masked.length; i++) masked[i] ^= key[i & 3];
  return Buffer.concat([Buffer.from(head), key, masked]);
}

/** Opens a raw TCP connection and performs the upgrade. */
function rawConnect(port, protocol = SUBPROTOCOL) {
  return new Promise((resolve, reject) => {
    const sock = connect(port, '127.0.0.1');
    let buf = Buffer.alloc(0);
    let upgraded = false;
    const frames = [];
    const waiters = [];
    const ended = new Promise((r) => sock.on('close', r));
    sock.on('error', () => {});
    sock.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      if (!upgraded) {
        const i = buf.indexOf('\r\n\r\n');
        if (i === -1) return;
        const head = buf.subarray(0, i).toString();
        buf = buf.subarray(i + 4);
        if (!head.startsWith('HTTP/1.1 101')) return reject(new Error(head.split('\r\n')[0]));
        upgraded = true;
        resolve(api);
      }
      for (;;) {
        if (buf.length < 2) break;
        let len = buf[1] & 0x7f;
        let off = 2;
        if (len === 126) {
          if (buf.length < 4) break;
          len = buf.readUInt16BE(2);
          off = 4;
        } else if (len === 127) {
          if (buf.length < 10) break;
          len = buf.readUInt32BE(6);
          off = 10;
        }
        if (buf.length < off + len) break;
        const f = { fin: (buf[0] & 0x80) !== 0, opcode: buf[0] & 0x0f, payload: buf.subarray(off, off + len) };
        buf = buf.subarray(off + len);
        const w = waiters.shift();
        if (w) w(f);
        else frames.push(f);
      }
    });
    const api = {
      sock,
      ended,
      write: (b) => sock.write(b),
      next: () => frames.length
        ? Promise.resolve(frames.shift())
        : new Promise((r, j) => {
          const t = setTimeout(() => j(new Error('no frame')), 2000);
          waiters.push((f) => { clearTimeout(t); r(f); });
        }),
    };
    sock.write(
      'GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
      `Sec-WebSocket-Key: ${randomBytes(16).toString('base64')}\r\nSec-WebSocket-Version: 13\r\n` +
      (protocol ? `Sec-WebSocket-Protocol: ${protocol}\r\n` : '') + '\r\n',
    );
  });
}

describe('WebSocket server', () => {
  let srv;
  before(async () => { srv = await echoServer(70000); });
  after(() => new Promise((r) => { srv.http.closeAllConnections(); srv.http.close(r); }));

  test('echo with the built-in WebSocket client', async () => {
    const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/ws`, SUBPROTOCOL);
    ws.binaryType = 'arraybuffer';
    await new Promise((r) => ws.addEventListener('open', r, { once: true }));
    assert.equal(ws.protocol, SUBPROTOCOL);
    const got = [];
    const done = new Promise((r) => ws.addEventListener('message', (e) => {
      got.push(e.data);
      if (got.length === 4) r();
    }));
    const big = 'x'.repeat(65000);
    ws.send('привет');
    ws.send(new Uint8Array([1, 2, 3]));
    ws.send(big);
    ws.send('');
    await done;
    assert.equal(got[0], 'привет');
    assert.deepEqual([...new Uint8Array(got[1])], [1, 2, 3]);
    assert.equal(got[2], big);
    assert.equal(got[3], '');
    ws.close();
  });

  test('rejects upgrades without the subprotocol', async () => {
    await assert.rejects(rawConnect(srv.port, ''), /400/);
  });

  test('fragmented message with interleaved ping', async () => {
    const c = await rawConnect(srv.port);
    c.write(frame(0x1, 'hel', { fin: false }));
    c.write(frame(0x9, 'p'));
    c.write(frame(0x0, 'lo ', { fin: false }));
    c.write(frame(0x0, 'world'));
    const pong = await c.next();
    assert.equal(pong.opcode, 0xa);
    assert.equal(pong.payload.toString(), 'p');
    const msg = await c.next();
    assert.equal(msg.opcode, 0x1);
    assert.equal(msg.payload.toString(), 'hello world');
    c.sock.destroy();
  });

  test('frames split at arbitrary byte boundaries', async () => {
    const c = await rawConnect(srv.port);
    const data = Buffer.concat([frame(0x2, randomBytes(300)), frame(0x1, 'tail')]);
    for (let i = 0; i < data.length; i += 7) c.write(data.subarray(i, i + 7));
    assert.equal((await c.next()).payload.length, 300);
    assert.equal((await c.next()).payload.toString(), 'tail');
    c.sock.destroy();
  });

  for (const [name, bytes, code] of [
    ['unmasked frame', () => frame(0x1, 'x', { mask: false }), 1002],
    ['RSV bit', () => frame(0x1, 'x', { rsv: 0x40 }), 1002],
    ['unknown opcode', () => frame(0x3, 'x'), 1002],
    ['unexpected continuation', () => frame(0x0, 'x'), 1002],
    ['invalid UTF-8', () => frame(0x1, Buffer.from([0xff, 0xfe])), 1007],
    ['too large', () => frame(0x2, Buffer.alloc(70001)), 1009],
    ['fragmented control frame', () => frame(0x9, 'x', { fin: false }), 1002],
  ]) {
    test(`fails the connection on ${name}`, async () => {
      const c = await rawConnect(srv.port);
      c.write(bytes());
      const f = await c.next();
      assert.equal(f.opcode, 0x8);
      assert.equal(f.payload.readUInt16BE(0), code);
      await c.ended;
    });
  }

  test('server-initiated close handshake', async () => {
    const c = await rawConnect(srv.port);
    c.write(frame(0x1, 'close-me'));
    const f = await c.next();
    assert.equal(f.opcode, 0x8);
    assert.equal(f.payload.readUInt16BE(0), 4321);
    assert.equal(f.payload.subarray(2).toString(), 'bye');
    c.write(frame(0x8, f.payload.subarray(0, 2)));
    await c.ended;
    const deadline = Date.now() + 2000;
    while (!srv.closes.some((x) => x.code === 4321) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 5));
    }
    assert.ok(srv.closes.some((x) => x.code === 4321 && x.reason === 'bye'));
  });

  test('client-initiated close is echoed', async () => {
    const c = await rawConnect(srv.port);
    c.write(frame(0x8, Buffer.from([0x03, 0xe8])));
    const f = await c.next();
    assert.equal(f.opcode, 0x8);
    assert.equal(f.payload.readUInt16BE(0), 1000);
    await c.ended;
  });
});
