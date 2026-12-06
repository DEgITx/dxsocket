// Test helpers: a server on a random port and a raw protocol client speaking PROTOCOL.md
// directly over Node's built-in WebSocket.

import { createServer } from 'node:http';
import { Server } from '../../src/server/index.js';
import { decode, encode } from '../../src/shared/codec.js';
import { SUBPROTOCOL, T } from '../../src/shared/constants.js';

/**
 * @param {import('../../src/server/server.js').ServerOptions} [opts]
 */
export async function startServer(opts = {}) {
  const http = createServer((req, res) => res.writeHead(404).end());
  const errors = [];
  const io = new Server(http, { onError: (err) => errors.push(err), ...opts });
  await new Promise((r) => http.listen(0, '127.0.0.1', r));
  const { port } = /** @type {import('node:net').AddressInfo} */ (http.address());
  return {
    io,
    http,
    port,
    errors,
    url: `ws://127.0.0.1:${port}${io.opts.path}`,
    close: () => new Promise((r) => io.close(() => r())),
  };
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Generates a client-side sid/token. */
export function newId() {
  return Buffer.from(crypto.getRandomValues(new Uint8Array(16))).toString('base64url');
}

const SKIP = new Set([T.ACK, T.PING, T.PONG]);

export class RawClient {
  /** @type {WebSocket} */
  ws;
  /** @type {unknown[][]} */
  #queue = [];
  /** @type {((m: unknown[]) => void)[]} */
  #waiters = [];
  /** Every message received, including control ones. */
  log = [];
  /** @type {Promise<{ code: number, reason: string }>} */
  closed;
  autoPong = true;

  /**
   * @param {string} url
   * @param {{ protocols?: string | string[] }} [opts]
   * @returns {Promise<RawClient>}
   */
  static connect(url, opts = {}) {
    const c = new RawClient();
    const ws = new WebSocket(url, opts.protocols ?? SUBPROTOCOL);
    ws.binaryType = 'arraybuffer';
    c.ws = ws;
    c.closed = new Promise((resolve) => {
      ws.addEventListener('close', (e) => resolve({ code: e.code, reason: e.reason }));
    });
    ws.addEventListener('message', (e) => {
      const msg = decode(typeof e.data === 'string' ? e.data : new Uint8Array(e.data));
      c.log.push(msg);
      if (msg[0] === T.PING && c.autoPong) c.send([T.PONG, 0]);
      const w = c.#waiters.shift();
      if (w) w(msg);
      else c.#queue.push(msg);
    });
    return new Promise((resolve, reject) => {
      ws.addEventListener('open', () => resolve(c), { once: true });
      ws.addEventListener('error', (e) => reject(new Error(`WebSocket error: ${e.message ?? e.type}`)), { once: true });
    });
  }

  /** @param {unknown[]} msg */
  send(msg) {
    this.ws.send(encode(msg));
  }

  /**
   * Next message (ACK/PING/PONG are skipped unless `raw`).
   * @param {{ raw?: boolean, timeout?: number }} [opts]
   * @returns {Promise<unknown[]>}
   */
  async next({ raw = false, timeout = 2000 } = {}) {
    for (;;) {
      const msg = await this.#take(timeout);
      if (raw || !SKIP.has(/** @type {number} */ (msg[0]))) return msg;
    }
  }

  #take(timeout) {
    const m = this.#queue.shift();
    if (m) return Promise.resolve(m);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const i = this.#waiters.indexOf(w);
        if (i !== -1) this.#waiters.splice(i, 1);
        reject(new Error('timeout waiting for a message'));
      }, timeout);
      const w = (msg) => {
        clearTimeout(timer);
        resolve(msg);
      };
      this.#waiters.push(w);
    });
  }

  /** Asserts that nothing (except control messages) arrives within `ms`. */
  async nothing(ms = 100) {
    try {
      const m = await this.next({ timeout: ms });
      throw new Error(`unexpected message ${JSON.stringify(m)}`);
    } catch (err) {
      if (!/timeout waiting/.test(err.message)) throw err;
    }
  }

  /**
   * Sends HELLO and waits for WELCOME (or ERROR).
   * @param {Record<string, unknown>} [hello]
   */
  async hello(hello = {}) {
    this.send([T.HELLO, hello]);
    const msg = await this.next();
    return /** @type {any} */ (msg);
  }

  close(code = 1000) {
    this.ws.close(code);
    return this.closed;
  }
}
