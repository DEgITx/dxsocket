// Uploads (PROTOCOL.md §3.4): a file arrives in parts, each an ordinary HTTP request, and is written
// straight to the disk. The state is on the disk too, so an upload goes on after a restart.

import { createHash } from 'node:crypto';
import { mkdir, open, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { FailCode, ID_RE } from '../shared/constants.js';
import { ProtocolError, RemoteError } from '../shared/errors.js';

/**
 * @typedef {object} UploadInfo
 * @property {string} id a secret of the client: do not show it to others
 * @property {number} size bytes
 * @property {any} meta what the client sent along; not checked by anybody yet
 */

/**
 * @typedef {object} UploadOptions
 * @property {string} dir directory of unfinished uploads, created if needed. On the disk where the files
 *   go in the end, moving them is instant
 * @property {number} [maxSize] bytes, default 100 MiB
 * @property {number} [expires] ms, how long unfinished uploads and answers are kept, default 48 hours
 * @property {(socket: import('./socket.js').Socket, upload: UploadInfo) => unknown} [check] called once, before
 *   the first byte; throw a RemoteError to refuse
 * @property {(socket: import('./socket.js').Socket) => string | number | null | undefined} [owner] whose
 *   upload it is: only the same owner can continue it
 */

/**
 * @typedef {(socket: import('./socket.js').Socket, file: UploadInfo & { path: string }) => unknown} UploadHandler
 */

/** @typedef {{ result: unknown } | { error: { code: string, message: string, data?: unknown } }} Outcome */

/**
 * @typedef {object} State content of `<key>.json`; the received bytes are in `<key>.part`
 * @property {number} size
 * @property {any} meta
 * @property {string | number | null} owner
 * @property {Outcome} [outcome]
 */

const HEAD_MAX = 65536;
/** Parts one session may be sending at a time. */
const MAX_RECEIVING = 8;
const SWEEP_INTERVAL = 60 * 60 * 1000;

/** @type {WeakMap<import('./session.js').Session, number>} */
const receiving = new WeakMap();

/**
 * @param {import('./server.js').Server} server
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 */
export async function handleUploadRequest(server, req, res) {
  // leaving the loop early must not destroy the connection: the response still has to go out
  const body = req.iterator({ destroyOnReturn: false });
  let head;
  let first;
  try {
    ({ head, first } = await readHead(body));
  } catch (err) {
    if (!(err instanceof ProtocolError)) return; // the client is gone
    res.writeHead(400, { 'Content-Type': 'text/plain; charset=UTF-8', Connection: 'close' });
    res.end(err.message);
    return;
  }

  const session = server._findSession(head.sid, head.token);
  let answer;
  if (!session) answer = { retry: 'session' };
  else if ((receiving.get(session) ?? 0) >= MAX_RECEIVING) answer = { retry: 'busy' };
  else {
    receiving.set(session, (receiving.get(session) ?? 0) + 1);
    session.httpBegin();
    try {
      const store = session.nsp._uploads.get(head.name);
      answer = store
        ? await store.receive(session.socket, head, { req, first, body }, res)
        : { error: { code: FailCode.NO_HANDLER, message: `no upload handler for "${head.name}"` } };
    } finally {
      receiving.set(session, (receiving.get(session) ?? 1) - 1);
      session.httpEnd();
    }
  }
  if (!answer || res.destroyed) return;
  try {
    for await (const _ of body); // what was not needed; a response before that can get lost
  } catch {
    return;
  }
  const json = Buffer.from(JSON.stringify(answer));
  res.writeHead(200, {
    'Content-Type': 'application/json; charset=UTF-8',
    'Content-Length': json.length,
    'Cache-Control': 'no-store',
  });
  res.end(json);
}

/**
 * @param {AsyncIterator<Buffer>} body
 * @returns {Promise<{ head: UploadHead, first: Buffer }>} the head and the data that came along with it
 */
async function readHead(body) {
  let buf = Buffer.alloc(0);
  let end = 4;
  while (buf.length < end) {
    const { done, value } = await body.next();
    if (done) throw new ProtocolError('incomplete head');
    buf = buf.length === 0 ? value : Buffer.concat([buf, value]);
    if (buf.length >= 4) end = 4 + buf.readUInt32BE(0);
    if (end > 4 + HEAD_MAX) throw new ProtocolError('head is too large');
  }
  return { head: parseHead(buf.subarray(4, end)), first: buf.subarray(end) };
}

/**
 * @typedef {object} UploadHead
 * @property {string} sid
 * @property {string} token
 * @property {string} name
 * @property {string} id
 * @property {number} size
 * @property {any} meta
 * @property {number} [offset]
 * @property {number} wait
 * @property {boolean} cancel
 */

/**
 * @param {Buffer} bytes
 * @returns {UploadHead}
 */
function parseHead(bytes) {
  let h;
  try {
    h = JSON.parse(bytes.toString('utf8'));
  } catch {
    throw new ProtocolError('malformed head');
  }
  const length = (v) => Number.isSafeInteger(v) && v >= 0;
  if (h === null || typeof h !== 'object') throw new ProtocolError('malformed head');
  if (typeof h.sid !== 'string' || typeof h.token !== 'string') throw new ProtocolError('invalid session');
  if (typeof h.name !== 'string' || !h.name) throw new ProtocolError('invalid name');
  if (typeof h.id !== 'string' || !ID_RE.test(h.id)) throw new ProtocolError('invalid id');
  if (!length(h.size)) throw new ProtocolError('invalid size');
  if (h.offset !== undefined && !(length(h.offset) && h.offset <= h.size)) throw new ProtocolError('invalid offset');
  return {
    sid: h.sid,
    token: h.token,
    name: h.name,
    id: h.id,
    size: h.size,
    meta: h.meta,
    offset: h.offset,
    wait: h.wait > 0 ? Number(h.wait) : 0,
    cancel: h.cancel === true,
  };
}

/** The uploads of one handler. */
export class UploadStore {
  #server;
  #scope;
  /** @type {Required<Pick<UploadOptions, 'dir' | 'maxSize' | 'expires'>> & UploadOptions} */
  #opts;
  #handler;
  /** The directory is being created. @type {Promise<unknown>} */
  #ready;
  /** Requests of one upload are processed one after another. @type {Map<string, Promise<unknown>>} */
  #locks = new Map();
  /** Requests that are being written to the disk. @type {Map<string, import('node:http').IncomingMessage>} */
  #receivers = new Map();
  /** Complete files the application is processing. @type {Map<string, Promise<Outcome>>} */
  #running = new Map();

  /**
   * @param {import('./server.js').Server} server
   * @param {string} scope tells apart the uploads of handlers that share a directory
   * @param {UploadOptions} opts
   * @param {UploadHandler} handler
   */
  constructor(server, scope, opts, handler) {
    if (!opts?.dir) throw new TypeError('handleUpload() needs a directory: { dir }');
    if (typeof handler !== 'function') throw new TypeError('handleUpload() needs a handler');
    this.#server = server;
    this.#scope = scope;
    this.#opts = { ...opts, maxSize: opts.maxSize ?? 100 * 1024 * 1024, expires: opts.expires ?? 48 * 60 * 60 * 1000 };
    this.#handler = handler;
    this.#ready = mkdir(opts.dir, { recursive: true });
    this.#ready.catch((err) => server._reportError(err, null, 'upload directory'));
    const sweep = () => this.#sweep().catch((err) => server._reportError(err, null, 'upload cleanup'));
    const timer = setInterval(() => {
      if (server._isClosed()) clearInterval(timer);
      else sweep();
    }, Math.max(10, Math.min(SWEEP_INTERVAL, this.#opts.expires / 2)));
    timer.unref();
    sweep();
  }

  /**
   * @param {import('./socket.js').Socket} socket
   * @param {UploadHead} head
   * @param {{ req: import('node:http').IncomingMessage, first: Buffer, body: AsyncIterable<Buffer> }} data
   * @param {import('node:http').ServerResponse} res
   * @returns {Promise<object | null>} the response, null if the client is gone
   */
  async receive(socket, head, data, res) {
    // not the id: it comes from the client and is a secret
    const key = createHash('sha256').update(JSON.stringify([this.#scope, head.id])).digest('hex');
    // The client has given up the previous request, even if we do not see it yet (a half-open connection).
    this.#receivers.get(key)?.destroy();
    let answer;
    try {
      answer = await this.#locked(key, () => this.#process(key, socket, head, data));
    } catch (err) {
      this.#server._reportError(err, socket, 'upload');
      return { error: { code: FailCode.INTERNAL, message: 'internal error' } };
    }
    const running = this.#running.get(key);
    if (!answer || !running) return answer;
    return await new Promise((resolve) => {
      const later = () => resolve({ offset: head.size, wait: true });
      const timer = setTimeout(later, Math.min(head.wait, this.#server.opts.httpWaitMax));
      res.once('close', later);
      running.then((outcome) => {
        clearTimeout(timer);
        resolve(outcome);
      });
    });
  }

  /**
   * @template T
   * @param {string} key
   * @param {() => Promise<T>} fn
   * @returns {Promise<T>}
   */
  async #locked(key, fn) {
    const previous = this.#locks.get(key);
    const run = (async () => {
      await previous?.catch(() => {});
      return await fn();
    })();
    this.#locks.set(key, run);
    try {
      return await run;
    } finally {
      if (this.#locks.get(key) === run) this.#locks.delete(key);
    }
  }

  /** @returns {Promise<object | null>} */
  async #process(key, socket, head, data) {
    const { check, maxSize } = this.#opts;
    const owner = this.#opts.owner?.(socket) ?? null;
    const info = { id: head.id, size: head.size, meta: head.meta };
    let upload = await this.#load(key);
    if (upload && (upload.state.size !== head.size || upload.state.owner !== owner)) {
      return { error: { code: FailCode.APP, message: 'this is another upload' } };
    }
    if (head.cancel) {
      if (upload && !this.#running.has(key)) await this.#remove(key);
      return { offset: 0 };
    }
    if (upload?.state.outcome) return upload.state.outcome;
    if (!upload) {
      if (head.size > maxSize) {
        return { error: { code: FailCode.APP, message: 'the file is too large', data: { maxSize } } };
      }
      try {
        await check?.(socket, info);
      } catch (err) {
        return { error: this.#failure(err, socket) };
      }
      upload = { state: { size: head.size, meta: head.meta, owner }, received: 0 };
      await writeFile(this.#path(key, 'part'), '');
      await this.#save(key, upload.state);
    }
    if (this.#running.has(key)) return { offset: head.size, wait: true };

    if (head.offset === upload.received && head.offset < head.size) {
      const { position, gone } = await this.#write(key, upload.received, head.size, data);
      upload.received = position;
      if (gone) return null;
    }
    if (upload.received < head.size) return { offset: upload.received };
    this.#running.set(key, this.#finish(key, socket, { ...info, meta: upload.state.meta }, upload.state));
    return { offset: head.size, wait: true };
  }

  /**
   * Appends the data of a request to the file. Every write is awaited, so a slow disk slows the client down
   * instead of filling the memory. What has been written stays, also when the connection breaks.
   */
  async #write(key, position, size, { req, first, body }) {
    const file = await open(this.#path(key, 'part'), 'r+');
    this.#receivers.set(key, req);
    let gone = false;
    const write = async (chunk) => {
      const data = chunk.subarray(0, size - position); // more than that is not ours
      for (let done = 0; done < data.length;) {
        const { bytesWritten } = await file.write(data, done, data.length - done, position);
        done += bytesWritten;
        position += bytesWritten;
      }
    };
    try {
      if (first.length > 0) await write(first);
      const chunks = body[Symbol.asyncIterator]();
      for (;;) {
        let next;
        try {
          next = await chunks.next();
        } catch {
          gone = true;
          break;
        }
        if (next.done) break;
        await write(next.value);
      }
    } finally {
      if (this.#receivers.get(key) === req) this.#receivers.delete(key);
      await file.close();
    }
    return { position, gone };
  }

  /**
   * Gives the complete file to the application and remembers what came out.
   * @returns {Promise<Outcome>}
   */
  async #finish(key, socket, info, state) {
    const path = this.#path(key, 'part');
    /** @type {Outcome} */
    let outcome;
    try {
      const result = await this.#handler(socket, { ...info, path });
      outcome = { result: JSON.parse(JSON.stringify(result ?? null)) };
    } catch (err) {
      outcome = { error: this.#failure(err, socket) };
    }
    try {
      await this.#save(key, { ...state, outcome });
      await rm(path, { force: true }); // unless the application has moved it
    } catch (err) {
      this.#server._reportError(err, socket, 'upload');
    }
    this.#running.delete(key);
    return outcome;
  }

  #failure(err, socket) {
    if (err instanceof RemoteError) {
      return { code: FailCode.APP, message: err.message, ...(err.data === undefined ? {} : { data: err.data }) };
    }
    this.#server._reportError(err, socket, 'upload');
    return { code: FailCode.INTERNAL, message: 'internal error' };
  }

  // ---------------------------------------------------------------- disk

  /** @param {'part' | 'json' | 'tmp'} type */
  #path(key, type) {
    return join(this.#opts.dir, `${key}.${type}`);
  }

  /** @returns {Promise<{ state: State, received: number } | null>} */
  async #load(key) {
    await this.#ready;
    /** @type {State} */
    let state;
    try {
      state = JSON.parse(await readFile(this.#path(key, 'json'), 'utf8'));
    } catch (err) {
      if (err.code && err.code !== 'ENOENT') throw err;
      return null; // or it was cut off by a power failure
    }
    if (state.outcome || this.#running.has(key)) return { state, received: state.size };
    try {
      return { state, received: (await stat(this.#path(key, 'part'))).size };
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
      return null; // the server died while the application was processing the file
    }
  }

  /** @param {State} state */
  async #save(key, state) {
    await writeFile(this.#path(key, 'tmp'), JSON.stringify(state));
    await rename(this.#path(key, 'tmp'), this.#path(key, 'json'));
  }

  async #remove(key) {
    for (const type of /** @type {const} */ (['json', 'part', 'tmp'])) await rm(this.#path(key, type), { force: true });
  }

  /** Deletes what nobody has touched for `expires`. */
  async #sweep() {
    /** @type {Map<string, number>} */
    const touched = new Map();
    await this.#ready;
    for (const name of await readdir(this.#opts.dir)) {
      const key = /^([0-9a-f]{64})\.(?:part|json|tmp)$/.exec(name)?.[1];
      if (!key) continue; // not ours
      const { mtimeMs } = await stat(join(this.#opts.dir, name)).catch(() => ({ mtimeMs: 0 }));
      touched.set(key, Math.max(touched.get(key) ?? 0, mtimeMs));
    }
    for (const [key, at] of touched) {
      if (Date.now() - at <= this.#opts.expires || this.#running.has(key) || this.#locks.has(key)) continue;
      await this.#locked(key, () => this.#remove(key));
    }
  }
}
