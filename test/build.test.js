// The browser bundles (scripts/build.js): built into a temp dir, then used against a server.
// The classic script runs with Node-only globals hidden, as a check that it needs web APIs only.

import { test, describe, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { build } from '../scripts/build.js';
import { startServer } from './helpers/raw-client.js';

const NODE_ONLY = ['process', 'Buffer', 'require', 'module', 'global', 'setImmediate', '__dirname'];

let dir;
let paths;
let env;

before(async () => {
  dir = await mkdtemp(join(tmpdir(), 'dxsocket-build-'));
  paths = await build(dir);
  env = await startServer();
  env.io.handle('add', (socket, a, b) => a + b);
  env.io.on('connection', (socket) => socket.emit('hello', new Uint8Array([1, 2, 3])));
});

after(async () => {
  await env.close();
  await rm(dir, { recursive: true, force: true });
});

/** @param {{ io: Function }} api */
async function roundTrip(api) {
  const s = api.io(`http://127.0.0.1:${env.port}`);
  try {
    const hello = new Promise((r) => s.once('hello', r));
    assert.equal(await s.request('add', 2, 3), 5);
    assert.deepEqual([...(await hello)], [1, 2, 3]);
    if (!s.connected) await new Promise((r) => s.once('connect', r));
    assert.equal(s.transport, 'websocket');
  } finally {
    s.disconnect();
  }
}

describe('browser bundles', () => {
  test('the bundles use no Node-only globals', async () => {
    for (const p of Object.values(paths)) {
      const code = await readFile(p, 'utf8');
      for (const name of NODE_ONLY) {
        assert.ok(!new RegExp(`\\b${name}\\b`).test(code), `${p} mentions ${name}`);
      }
    }
  });

  test('ES module', async () => {
    const api = await import(pathToFileURL(paths.esm).href);
    assert.equal(api.default, api.io);
    assert.equal(typeof api.RemoteError, 'function');
    await roundTrip(api);
  });

  test('classic script exposes window.dxsocket', async () => {
    const code = await readFile(paths.iife, 'utf8');
    // eslint-disable-next-line no-new-func
    const run = new Function(...NODE_ONLY, `${code}\nreturn dxsocket;`);
    const api = run(...NODE_ONLY.map(() => undefined));
    assert.deepEqual(Object.keys(api).sort(), ['RemoteError', 'SessionLostError', 'Socket', 'TimeoutError', 'io']);
    await roundTrip(api);
  });
});
