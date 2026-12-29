import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { mkdtemp, readFile, readdir, rename, rm, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { io as connect, RemoteError, SessionLostError } from '../src/client/index.js';
import { newId, sleep, startServer } from './helpers/raw-client.js';
import { startProxy } from './helpers/proxy.js';

const sha = (b) => createHash('sha256').update(b).digest('hex');
const FAST = { reconnectionDelay: 20, reconnectionDelayMax: 100, ackDelay: 10 };

const at = (port) => `http://127.0.0.1:${port}`;

let root;
before(async () => { root = await mkdtemp(join(tmpdir(), 'dxsocket-upload-')); });
after(() => rm(root, { recursive: true, force: true }));
let dirs = 0;
const newDir = () => join(root, String(++dirs));

/** A server whose handler returns the hash of the file; `runs` counts its calls. */
async function setup({ dir = newDir(), opts = {}, handler, serverOpts } = {}) {
  const server = await startServer({ pingInterval: 300, pingTimeout: 300, ...serverOpts });
  const runs = [];
  server.io.use((socket, next) => { socket.data.user = socket.handshake.auth.user; next(); });
  server.io.handleUpload('file', { dir, owner: (s) => s.data.user, ...opts }, handler ?? (async (socket, file) => {
    runs.push(file);
    return { hash: sha(await readFile(file.path)), size: file.size, meta: file.meta };
  }));
  return { ...server, dir, runs };
}

const until = async (condition, ms = 5000) => {
  const end = Date.now() + ms;
  while (!(await condition())) {
    if (Date.now() > end) throw new Error('timeout');
    await sleep(5);
  }
};

/** Speaks the protocol directly. */
const raw = async (server, head, data = Buffer.alloc(0), { query = '&upload=1' } = {}) => {
  const json = Buffer.isBuffer(head) ? head : Buffer.from(JSON.stringify(head));
  const length = Buffer.alloc(4);
  length.writeUInt32BE(json.length);
  const res = await fetch(`http://127.0.0.1:${server.port}/dxsocket?v=1${query}`, {
    method: 'POST', body: Buffer.concat([length, json, data]), headers: { 'Content-Type': 'application/octet-stream' },
  });
  const text = await res.text();
  return res.status === 200 ? JSON.parse(text) : { status: res.status, text };
};
/** A session made with one HTTP batch. */
const session = async (server, user) => {
  const ids = { sid: newId(), token: newId() };
  const res = await fetch(`http://127.0.0.1:${server.port}/dxsocket?v=1`, {
    method: 'POST', body: JSON.stringify([[0, { ...ids, create: true, ack: 0, auth: { user } }]]),
  });
  assert.equal(res.status, 200);
  return ids;
};

describe('uploads', () => {
  test('a file, its metadata and the result, with progress', async () => {
    const s = await setup();
    const c = connect(at(s.port), FAST);
    const data = randomBytes(3_000_000);
    const progress = [];
    const up = c.upload('file', new Blob([data]), { meta: { name: 'кот.jpg' }, onProgress: (n, total) => progress.push([n, total]) });
    assert.match(up.id, /^[\w-]{22}$/);
    assert.deepEqual(await up, { hash: sha(data), size: data.length, meta: { name: 'кот.jpg' } });
    assert.equal(s.runs[0].id, up.id);
    assert.deepEqual(progress.at(-1), [data.length, data.length]);
    assert.ok(progress.length > 2 && progress.every(([n], i) => i === 0 || n >= progress[i - 1][0]));
    await until(async () => (await readdir(s.dir)).every((f) => f.endsWith('.json'))); // the bytes are gone
    c.disconnect();
    await s.close();
  });

  test('bytes, text, an empty file, a handler without a result', async () => {
    const got = [];
    const s = await setup({ handler: async (_, file) => { got.push((await readFile(file.path)).toString()); } });
    const c = connect(at(s.port), FAST);
    assert.equal(await c.upload('file', new Uint8Array([97, 98])), null);
    await c.upload('file', 'текст');
    await c.upload('file', new Blob([]));
    assert.deepEqual(got, ['ab', 'текст', '']);
    c.disconnect();
    await s.close();
  });

  test('the handler can move the file away', async () => {
    const target = join(root, 'moved');
    const s = await setup({ handler: (_, file) => rename(file.path, target) });
    const c = connect(at(s.port), FAST);
    await c.upload('file', 'hello');
    assert.equal(await readFile(target, 'utf8'), 'hello');
    assert.deepEqual(s.errors, []);
    c.disconnect();
    await s.close();
  });

  test('refusals: check, maxSize, handler, crash, unknown name', async () => {
    const s = await setup({
      opts: {
        maxSize: 1000,
        check: (socket, { size, meta }) => { if (meta === 'bad') throw new RemoteError('not allowed', { size }); },
      },
      handler: (_, file) => { throw file.meta === 'broken' ? new RemoteError('not a video') : new Error('secret'); },
    });
    const c = connect(at(s.port), FAST);
    await assert.rejects(c.upload('file', 'abc', { meta: 'bad' }), { name: 'RemoteError', message: 'not allowed', code: 'APP', data: { size: 3 } });
    await assert.rejects(c.upload('file', new Uint8Array(1001)), { message: 'the file is too large', data: { maxSize: 1000 } });
    assert.deepEqual(await readdir(s.dir), []);
    await assert.rejects(c.upload('file', 'abc', { meta: 'broken' }), { message: 'not a video' });
    assert.deepEqual(s.errors, []);
    await assert.rejects(c.upload('file', 'abc'), { code: 'INTERNAL', message: 'internal error' });
    assert.equal(s.errors[0].message, 'secret');
    await assert.rejects(c.upload('nothing', 'abc'), { code: 'NO_HANDLER' });
    c.disconnect();
    await s.close();
  });

  test('messages are not held up by a slow upload, the memory does not hold the file', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const c = connect(at(p.port), FAST);
    s.io.handle('ping', () => 'pong');
    await c.request('ping');
    p.throttle(400_000);
    const up = c.upload('file', new Uint8Array(400_000));
    await sleep(100);
    const startedAt = Date.now();
    await c.request('ping');
    assert.ok(Date.now() - startedAt < 300);
    await up;
    c.disconnect();
    await p.close();
    await s.close();
  });

  test('connections break again and again', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const c = connect(at(p.port), FAST);
    const data = randomBytes(2_000_000);
    p.throttle(4_000_000);
    const up = c.upload('file', data);
    let done = false;
    up.then(() => { done = true; });
    let kills = 0;
    while (!done && kills < 100) {
      await sleep(60);
      if (!done) { p.kill(); kills++; }
    }
    assert.equal((await up).hash, sha(data));
    assert.ok(kills >= 3, `${kills} kills`);
    assert.equal(s.runs.length, 1);
    // what had arrived was not sent again: a part is several times larger than what fits between two kills
    assert.ok(p.bytes.up < data.length * 2, `sent ${p.bytes.up}`);
    c.disconnect();
    await p.close();
    await s.close();
  });

  test('a connection that dies silently', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const c = connect(at(p.port), FAST);
    await new Promise((r) => c.once('connect', r));
    const data = randomBytes(1_000_000);
    p.throttle(2_000_000);
    const startedAt = Date.now();
    let loaded = 0;
    const up = c.upload('file', data, { onProgress: (n) => { loaded = n; } });
    await until(() => loaded > 0);
    p.stall(60_000); // the network has changed, nobody closes the old connections
    assert.equal((await up).hash, sha(data));
    // noticed by the heartbeat (600 ms here), not by the timeout of the request (10 s)
    assert.ok(Date.now() - startedAt < 5000, `${Date.now() - startedAt} ms`);
    c.disconnect();
    await p.close();
    await s.close();
  });

  test('many files through a network that fails in every way, and a server that restarts', async () => {
    let s = await setup();
    const p = await startProxy(s.port);
    const c = connect(at(p.port), FAST);
    p.throttle(3_000_000);
    const runs = [s.runs];
    const files = Array.from({ length: 12 }, (_, i) => randomBytes(20_000 + 120_000 * (i % 5)));
    let done = 0;
    const all = files.map((f, i) => c.upload('file', f, { meta: i }).then((r) => { done++; return r; }));
    for (let i = 0; done < files.length && i < 200; i++) {
      await sleep(40 + Math.random() * 60);
      if (i === 8 || i === 20) {
        const { dir } = s;
        await s.close();
        s = await setup({ dir });
        runs.push(s.runs);
        p.retarget(s.port);
      } else if (i < 40) {
        if (Math.random() < 0.3) p.kill(0.5);
        else if (Math.random() < 0.2) p.stall(3000, 0.5);
      }
    }
    const results = await Promise.all(all);
    assert.deepEqual(results.map((r) => [r.meta, r.hash]), files.map((f, i) => [i, sha(f)]));
    // Nothing twice, except what was being processed when a server went down: that one may be repeated.
    const ids = runs.flat().map((f) => f.id);
    assert.ok(ids.length - new Set(ids).size <= 6, `${ids.length} runs for ${files.length} files`);
    c.disconnect();
    await p.close();
    await s.close();
  });

  test('goes on in a new session after a restart of the server', async () => {
    const first = await setup();
    const p = await startProxy(first.port);
    const c = connect(at(p.port), FAST);
    await new Promise((r) => c.once('connect', r));
    const data = randomBytes(1_500_000);
    p.throttle(3_000_000);
    let loaded = 0;
    let restarted = false;
    const asked = [];
    const up = c.upload('file', data, { onProgress: (n) => { loaded = n; if (restarted) asked.push(n); } });
    await until(() => loaded > 0 && loaded < data.length);
    const loadedBefore = loaded;
    await first.close();
    restarted = true;
    const second = await setup({ dir: first.dir });
    p.retarget(second.port);
    assert.equal((await up).hash, sha(data));
    assert.equal(first.runs.length + second.runs.length, 1);
    assert.ok(asked[0] >= loadedBefore, 'did not start from the beginning');
    c.disconnect();
    await p.close();
    await second.close();
  });

  test('goes on from another client that knows the id, but only for the same user', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const data = randomBytes(1_200_000);
    const a = connect(at(p.port), { ...FAST, auth: { user: 1 } });
    p.throttle(2_000_000);
    let loaded = 0;
    const up = a.upload('file', data, { onProgress: (n) => { loaded = n; } });
    const lost = assert.rejects(up, SessionLostError);
    await until(() => loaded > 0);
    a.disconnect(); // the page is closed
    await lost;

    const thief = connect(at(s.port), { ...FAST, auth: { user: 2 } });
    await assert.rejects(thief.upload('file', data, { id: up.id }), { message: 'this is another upload' });
    const b = connect(at(s.port), { ...FAST, auth: { user: 1 } });
    const progress = [];
    const again = b.upload('file', data, { id: up.id, onProgress: (n) => progress.push(n) });
    assert.equal((await again).hash, sha(data));
    assert.ok(progress[0] >= loaded, 'did not start from the beginning');
    // the outcome is remembered
    assert.equal((await b.upload('file', data, { id: up.id })).hash, sha(data));
    assert.equal(s.runs.length, 1);
    await assert.rejects(b.upload('file', 'other', { id: up.id }), { message: 'this is another upload' });
    for (const x of [thief, b]) x.disconnect();
    await p.close();
    await s.close();
  });

  test('a slow handler runs once, however often the client asks', async () => {
    let runs = 0;
    const s = await setup({
      serverOpts: { httpWaitMax: 30 },
      handler: async () => { runs++; await sleep(250); return 'done'; },
    });
    const c = connect(at(s.port), FAST);
    assert.equal(await c.upload('file', 'abc'), 'done');
    assert.equal(runs, 1);
    c.disconnect();
    await s.close();
  });

  test('cancel', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const c = connect(at(p.port), FAST);
    await new Promise((r) => c.once('connect', r));
    p.throttle(1_000_000);
    const abort = new AbortController();
    let loaded = 0;
    const up = c.upload('file', new Uint8Array(3_000_000), { signal: abort.signal, onProgress: (n) => { loaded = n; } });
    const rejected = assert.rejects(up, /changed my mind/);
    await until(() => loaded > 0);
    abort.abort(new Error('changed my mind'));
    await rejected;
    p.throttle(0);
    await until(async () => (await readdir(s.dir)).length === 0);
    await assert.rejects(c.upload('file', 'x', { signal: AbortSignal.abort(new Error('before')) }), /before/);
    assert.equal(s.runs.length, 0);
    c.disconnect();
    await p.close();
    await s.close();
  });

  test('not more than maxUploads at a time', async () => {
    let now = 0;
    let most = 0;
    const s = await setup({
      handler: async (_, file) => { most = Math.max(most, ++now); await sleep(20); now--; return file.meta; },
    });
    const c = connect(at(s.port), { ...FAST, maxUploads: 2 });
    const all = Array.from({ length: 9 }, (_, i) => c.upload('file', `file ${i}`, { meta: i }));
    const failed = assert.rejects(c.upload('nothing', 'x')); // a failure gives its place back too
    assert.deepEqual(await Promise.all(all), [0, 1, 2, 3, 4, 5, 6, 7, 8]);
    await failed;
    assert.equal(most, 2);
    c.disconnect();
    await s.close();
  });

  test('before the first connection, and in long polling mode', async () => {
    const s = await setup();
    class Blocked { constructor() { setTimeout(() => this.onclose?.({ code: 1006 }), 1); } close() {} send() {} }
    const c = connect(at(s.port), { ...FAST, WebSocket: Blocked, pollAfter: 1 });
    assert.equal((await c.upload('file', 'abc')).size, 3);
    c.disconnect();
    assert.throws(() => connect(at(s.port), { ...FAST, http: false, autoConnect: false }).upload('file', 'x'), /HTTP/);
    await s.close();
  });

  test('a proxy that does not let large bodies through', async () => {
    const s = await setup();
    const { fetch } = globalThis;
    globalThis.fetch = async (url, init) =>
      (init.body.size > 100_000 ? new Response('', { status: 413 }) : fetch(url, init));
    try {
      const c = connect(at(s.port), { ...FAST, reconnectionDelay: 1 });
      const data = randomBytes(400_000);
      assert.equal((await c.upload('file', data)).hash, sha(data));
      c.disconnect();
    } finally {
      globalThis.fetch = fetch;
    }
    await s.close();
  });

  test('a file that cannot be read anymore is an error, not an endless retry', async () => {
    const s = await setup();
    const c = connect(at(s.port), FAST);
    const file = new Blob(['x'.repeat(1000)]);
    const gone = Object.assign(new Error('gone'), { name: 'NotReadableError' });
    file.slice = () => { const b = new Blob(['x'.repeat(1000)]); b.stream = () => { throw gone; }; b.arrayBuffer = () => Promise.reject(gone); return b; };
    const { fetch } = globalThis;
    globalThis.fetch = (url, init) => (String(url).includes('upload') ? Promise.reject(new TypeError('Failed to fetch')) : fetch(url, init));
    try {
      await assert.rejects(c.upload('file', file), { name: 'NotReadableError' });
    } finally {
      globalThis.fetch = fetch;
    }
    c.disconnect();
    await s.close();
  });
});

describe('upload protocol', () => {
  const head = (ids, more) => ({ ...ids, name: 'file', id: newId(), size: 10, ...more });

  test('malformed requests', async () => {
    const s = await setup();
    const ids = await session(s);
    for (const bad of [
      Buffer.from('{'), Buffer.from('null'), {}, head(ids, { id: '../../etc/passwd-------' }), head(ids, { id: 'short' }),
      head(ids, { size: -1 }), head(ids, { size: 1.5 }), head(ids, { size: '10' }), head(ids, { offset: 11 }),
      head(ids, { offset: -1 }), head(ids, { name: '' }), Buffer.alloc(70_000, 32),
    ]) {
      assert.equal((await raw(s, bad)).status, 400, JSON.stringify(bad).slice(0, 80));
    }
    const cut = await fetch(`http://127.0.0.1:${s.port}/dxsocket?v=1&upload=1`, { method: 'POST', body: new Uint8Array([0, 0]) });
    assert.equal(cut.status, 400);
    assert.deepEqual(await raw(s, head({ sid: newId(), token: newId() }), Buffer.alloc(10)), { retry: 'session' });
    assert.deepEqual(await raw(s, head({ ...ids, token: newId() })), { retry: 'session' });
    assert.equal(s.runs.length, 0);
    await s.close();
  });

  test('offsets, too much data, repeated parts', async () => {
    const s = await setup();
    const h = head(await session(s));
    assert.deepEqual(await raw(s, h), { offset: 0 }); // only asks
    assert.deepEqual(await raw(s, { ...h, offset: 0 }, Buffer.from('0123')), { offset: 4 });
    assert.deepEqual(await raw(s, { ...h, offset: 0 }, Buffer.from('xxxx')), { offset: 4 }); // a repeat
    assert.deepEqual(await raw(s, { ...h, offset: 6 }, Buffer.from('xxxx')), { offset: 4 }); // a gap
    assert.deepEqual(await raw(s, h), { offset: 4 });
    const done = await raw(s, { ...h, offset: 4, wait: 5000 }, Buffer.from('456789 and more'));
    assert.equal(done.result.hash, sha('0123456789'));
    assert.deepEqual(await raw(s, h), done);
    assert.equal(s.runs.length, 1);
    await s.close();
  });

  test('a new request replaces the one of a dead connection', async () => {
    const s = await setup();
    const p = await startProxy(s.port);
    const h = head(await session(s), { size: 300_000 });
    p.throttle(100_000);
    const data = randomBytes(300_000);
    const dead = raw({ port: p.port }, { ...h, offset: 0 }, data).then(() => 'answered', () => 'broken');
    let has = 0;
    await until(async () => (await readdir(s.dir)).some((f) => f.endsWith('.part')));
    await sleep(700);
    ({ offset: has } = await raw(s, h)); // while the old one is still being received
    assert.ok(has > 0 && has < 300_000, String(has));
    const done = await raw(s, { ...h, offset: has, wait: 5000 }, data.subarray(has));
    assert.equal(done.result.hash, sha(data));
    assert.equal(await dead, 'broken');
    await p.close();
    await s.close();
  });

  test('old uploads are deleted, other files are not', async () => {
    const dir = newDir();
    const first = await setup({ dir });
    const h = head(await session(first));
    await raw(first, { ...h, offset: 0 }, Buffer.from('0123'));
    await first.close();
    await rename(join(dir, (await readdir(dir)).find((f) => f.endsWith('.part'))), join(dir, 'mine.txt'));
    const old = new Date(Date.now() - 60_000);
    for (const f of await readdir(dir)) await utimes(join(dir, f), old, old);
    const second = await setup({ dir, opts: { expires: 30_000 } });
    await until(async () => (await readdir(dir)).join() === 'mine.txt');
    await second.close();
  });
});
