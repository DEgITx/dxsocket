// The client bundle in a real browser (Playwright): request/reply and binary, a transport killed
// mid-stream, the connection dying while offline, WebSockets blocked (long polling), and leaving
// the page (the server learns at once, by sendBeacon and over the WebSocket).
//
//   npx playwright install chromium   (once)
//   npm run browser                   BROWSERS=chromium,firefox,webkit npm run browser

import { test, describe, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as playwright from 'playwright';
import { Server } from '../src/server/index.js';
import { build } from '../scripts/build.js';

const BROWSERS = (process.env.BROWSERS ?? 'chromium').split(',');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const PAGE = `<!doctype html><meta charset="utf-8"><title>dxsocket</title>
<script type="module">
  import { io } from '/dxsocket.mjs';
  window.got = [];
  window.events = [];
  const socket = window.socket = io({ reconnectionDelay: 50, reconnectionDelayMax: 200, probeTimeout: 500 });
  socket.on('srv', (n) => window.got.push(n));
  socket.on('connect', () => window.events.push('connect:' + socket.recovered + ':' + socket.transport));
  socket.on('disconnect', (r) => window.events.push('disconnect:' + r));
  window.ready = true;
</script>`;

let dir;
let bundle;
let http;
let io;
let url;

before(async () => {
  dir = await mkdtemp(join(tmpdir(), 'dxsocket-browser-'));
  bundle = await readFile((await build(dir)).esm);
  http = createServer((req, res) => {
    if (req.url === '/') res.writeHead(200, { 'Content-Type': 'text/html' }).end(PAGE);
    else if (req.url === '/dxsocket.mjs') res.writeHead(200, { 'Content-Type': 'text/javascript' }).end(bundle);
    else res.writeHead(404).end();
  });
  io = new Server(http, { pingInterval: 1000, pingTimeout: 1000, ackDelay: 20 });
  io.handle('add', (socket, a, b) => a + b);
  io.handle('echo', (socket, x) => x);
  io.handleUpload('file', { dir: join(dir, 'uploads') }, async (socket, { path, size, meta }) => {
    let sum = 0;
    for (const byte of await readFile(path)) sum += byte;
    return { size, sum, name: meta.name };
  });
  await new Promise((r) => http.listen(0, '127.0.0.1', r));
  url = `http://127.0.0.1:${http.address().port}/`;
});

after(async () => {
  await new Promise((r) => io.close(() => r()));
  await rm(dir, { recursive: true, force: true });
});

async function waitFor(cond, timeout = 5000) {
  const deadline = Date.now() + timeout;
  while (!(await cond())) {
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await sleep(20);
  }
}

const nextConnection = () => new Promise((r) => io.once('connection', r));
const range = (from, to) => Array.from({ length: to - from }, (_, i) => from + i);

for (const name of BROWSERS) {
  describe(name, { timeout: 60000 }, () => {
    /** @type {import('playwright').Browser} */
    let browser;
    before(async () => {
      browser = await playwright[name].launch();
    });
    after(async () => {
      await browser?.close();
    });

    /** Opens the test page; returns the page and the server-side socket. */
    async function open(setup) {
      const context = await browser.newContext();
      const page = await context.newPage();
      if (setup) await setup(page, context);
      const conn = nextConnection();
      await page.goto(url);
      await page.waitForFunction(() => window.ready);
      const socket = await conn;
      return { context, page, socket };
    }

    test('requests, binary, server events', async () => {
      const { context, page, socket } = await open();
      assert.equal(await page.evaluate(() => window.socket.request('add', 2, 3)), 5);
      const back = await page.evaluate(async () => {
        const r = await window.socket.request('echo', { bytes: new Uint8Array([1, 2, 250]) });
        return { isU8: r.bytes instanceof Uint8Array, values: [...r.bytes] };
      });
      assert.deepEqual(back, { isU8: true, values: [1, 2, 250] });
      await page.waitForFunction(() => window.socket.connected && window.socket.transport === 'websocket');
      socket.emit('srv', 'hello');
      await page.waitForFunction(() => window.got.length === 1);
      await context.close();
    });

    test('large messages arrive in fragments', async () => {
      const { context, page, socket } = await open();
      await page.waitForFunction(() => window.socket.transport === 'websocket');
      const ws = socket._session.ws;
      const realSend = ws.send;
      let fragments = 0;
      ws.send = function (binary, parts, size) {
        if (parts[0][0] === 0x02 || parts[0][0] === 0x03) fragments++;
        return realSend.call(this, binary, parts, size);
      };
      const ok = await page.evaluate(async () => {
        const bytes = new Uint8Array(300000).map((_, i) => i * 7);
        const text = 'aж😀'.repeat(20000);
        const r = await window.socket.request('echo', { bytes, text });
        const t = await window.socket.request('echo', text);
        return r.text === text && t === text && r.bytes.length === bytes.length &&
          r.bytes.every((b, i) => b === bytes[i]);
      });
      assert.equal(ok, true);
      assert.ok(fragments > 20, `fragments were used (${fragments})`);
      await context.close();
    });

    test('transport killed mid-stream: exactly once, in order, both ways', async () => {
      const { context, page, socket } = await open();
      await page.waitForFunction(() => window.socket.connected);
      const serverGot = [];
      socket.on('cli', (n) => serverGot.push(n));
      const sending = page.evaluate(async () => {
        for (let i = 0; i < 200; i++) {
          window.socket.emit('cli', i);
          if (i % 20 === 0) await new Promise((r) => setTimeout(r, 10));
        }
      });
      for (let i = 0; i < 200; i++) {
        socket.emit('srv', i);
        if (i === 60 || i === 140) socket._session.ws?.terminate(); // connection reset
        if (i % 20 === 0) await sleep(10);
      }
      await sending;
      await waitFor(async () => serverGot.length === 200 && (await page.evaluate(() => window.got.length)) === 200);
      assert.deepEqual(serverGot, range(0, 200));
      assert.deepEqual(await page.evaluate(() => window.got), range(0, 200));
      await page.waitForFunction(() => window.socket.connected);
      const events = await page.evaluate(() => window.events);
      assert.ok(events.filter((e) => e.startsWith('connect:true')).length >= 1, events.join());
      assert.ok(!events.includes('connect:false:websocket') || events[0] === 'connect:false:websocket');
      assert.equal(io.sockets.sockets.size >= 1, true);
      await context.close();
    });

    test('connection dies while offline; back online: resumed, everything delivered once', async () => {
      const { context, page, socket } = await open();
      await page.waitForFunction(() => window.socket.connected);
      const serverGot = [];
      socket.on('cli', (n) => serverGot.push(n));
      // (Chromium's offline emulation leaves an open localhost WebSocket alone, so the
      // connection is also reset, as a phone losing its network would see it)
      await context.setOffline(true);
      socket._session.ws?.terminate();
      for (let i = 0; i < 50; i++) socket.emit('srv', i);
      await page.evaluate(() => {
        for (let i = 0; i < 50; i++) window.socket.emit('cli', i);
      });
      await sleep(500);
      await context.setOffline(false); // 'online' event → probe → reconnect
      await waitFor(async () => serverGot.length === 50 && (await page.evaluate(() => window.got.length)) === 50);
      assert.deepEqual(serverGot, range(0, 50));
      assert.deepEqual(await page.evaluate(() => window.got), range(0, 50));
      await page.waitForFunction(() => window.socket.connected);
      const events = await page.evaluate(() => window.events);
      assert.equal(events[0], 'connect:false:websocket');
      // the first reconnect may come over HTTP: WebSocket attempts failed while offline → long polling
      assert.ok(events.some((e) => e.startsWith('connect:true:')), events.join());
      assert.ok(!events.slice(1).some((e) => e.startsWith('connect:false')), events.join());
      await context.close();
    });

    test('WebSockets blocked: HTTP transport and long polling', async () => {
      const { context, page, socket } = await open(async (p) => {
        await p.routeWebSocket(/dxsocket/, (ws) => ws.close());
      });
      // requests work before (and without) the WebSocket
      assert.equal(await page.evaluate(() => window.socket.request('add', 40, 2)), 42);
      await page.waitForFunction(() => window.socket.connected, null, { timeout: 10000 });
      assert.equal(await page.evaluate(() => window.socket.transport), 'http');
      socket.emit('srv', 'pushed');
      await page.waitForFunction(() => window.got.includes('pushed'));
      assert.equal(socket.transport, 'http');
      await context.close();
    });

    // Leaving by navigation; Playwright's page.close() does not reliably run unload handlers to
    // completion in every engine, so it is not used here.
    test('a file goes on after broken connections and a reload of the page', async () => {
      const page = await browser.newPage();
      await page.goto(url);
      await page.waitForFunction(() => window.ready);
      const start = (id) => page.evaluate((id) => {
        const file = new File([new Uint8Array(30_000_000).fill(7)], 'a.bin');
        window.progress = [];
        window.up = window.socket.upload('file', file, { id, meta: { name: file.name }, onProgress: (n) => window.progress.push(n) });
        window.up.catch(() => {});
        return window.up.id;
      }, id);
      const id = await start();
      for (let i = 0; i < 3; i++) {
        await sleep(30);
        http.closeAllConnections();
      }
      await page.waitForFunction(() => window.progress.at(-1) > 0);
      const before = await page.evaluate(() => window.progress.at(-1));
      await page.reload();
      await page.waitForFunction(() => window.ready);
      assert.equal(await start(id), id);
      assert.deepEqual(await page.evaluate(() => window.up), { size: 30_000_000, sum: 210_000_000, name: 'a.bin' });
      assert.ok(await page.evaluate(() => window.progress[0]) >= before);
      await page.close();
    });

    test('leaving the page ends the session at once (WebSocket and sendBeacon)', async () => {
      for (const blockWs of [false, true]) {
        const { context, page, socket } = await open(blockWs
          ? (p) => p.routeWebSocket(/dxsocket/, (ws) => ws.close())
          : undefined);
        if (blockWs) await page.evaluate(() => window.socket.request('add', 1, 1));
        else await page.waitForFunction(() => window.socket.connected);
        const ended = new Promise((r) => socket.once('disconnect', r));
        const t0 = Date.now();
        await page.goto('about:blank');
        const reason = await Promise.race([ended, sleep(3000).then(() => 'timeout')]);
        assert.equal(reason, 'client namespace disconnect', `blockWs=${blockWs}`);
        assert.ok(Date.now() - t0 < 3000);
        await context.close();
      }
    });
  });
}
