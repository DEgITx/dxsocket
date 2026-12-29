// Client side of uploads (PROTOCOL.md §3.4). A file goes in parts, one after another; the browser reads each
// from the disk while it sends it, so the size of the file does not matter for the memory.

import { ID_RE } from '../shared/constants.js';
import { RemoteError } from '../shared/errors.js';
import { newId } from './id.js';

/**
 * @typedef {object} UploadParams
 * @property {any} [meta] JSON for the application, comes to the handler along with the file
 * @property {string} [id] of an upload started earlier, to continue it (e.g. after a reload of the page)
 * @property {(loaded: number, total: number) => void} [onProgress]
 * @property {AbortSignal} [signal] cancels the upload
 * @property {() => Promise<() => void>} [turn] internal: waits for the place in the queue
 */

/**
 * What an upload needs from the socket.
 * @typedef {object} UploadLink
 * @property {string} url
 * @property {'include' | 'same-origin'} credentials
 * @property {() => Promise<{ sid: string, token: string }>} session waits for an established session
 * @property {(attempt: number) => Promise<void>} pause backoff, ends early when the connection comes back
 * @property {() => AbortSignal} network aborted when the connection is found dead: the requests on their way are
 *   dead too, there is no need to wait for their timeout
 * @property {AbortSignal} signal aborted when the application disconnects the socket
 */

const MIN_PART = 128 * 1024;
const MAX_PART = 8 * 1024 * 1024;
const FIRST_PART = 256 * 1024;
/** What a part should take, ms. */
const PART_TIME = 2000;
/** Limits of a request, see PROTOCOL.md §3.4: ms, bytes per ms. */
const PART_TIMEOUT = 10000;
const SLOWEST = 16;
/** How long the server may hold the last response while the application processes the file, ms. */
const RESULT_WAIT = 20000;
/** Refused for good: trying again would give the same. */
const FATAL_STATUSES = new Set([400, 403, 404, 405]);

/** HTTP status other than 200. */
class UploadStatusError extends Error {
  /** @param {number} status */
  constructor(status) {
    super(`upload failed: HTTP ${status}`);
    this.name = 'UploadStatusError';
    this.status = status;
  }
}

/**
 * @param {UploadLink} link
 * @param {string} name
 * @param {Blob | ArrayBuffer | ArrayBufferView | string} data
 * @param {UploadParams} params
 * @returns {Promise<any> & { id: string }}
 */
export function startUpload(link, name, data, params) {
  const id = params.id ?? newId();
  if (!ID_RE.test(id)) throw new TypeError('invalid upload id');
  const file = data instanceof Blob ? data : new Blob([/** @type {any} */ (data)]);
  return Object.assign(sendFile(link, name, file, id, params), { id });
}

/**
 * @param {UploadLink} link
 * @param {string} name
 * @param {Blob} file
 * @param {string} id
 * @param {UploadParams} params
 */
async function sendFile(link, name, file, id, { meta, id: known, onProgress, signal, turn }) {
  const { size } = file;
  const stop = signal ? [link.signal, signal] : [link.signal];
  /** What the server has; undefined: ask it. @type {number | undefined} */
  let offset = known ? undefined : 0;
  let part = FIRST_PART;
  let largest = MAX_PART;
  /** Measured speed, bytes per ms. */
  let rate = 0;
  let failures = 0;
  const release = await turn?.();
  try {
    for (;;) {
      throwIfAborted(stop);
      const session = await untilAborted(link.session(), stop);
      const asking = offset === undefined || (offset === size && size > 0);
      const from = offset ?? 0;
      const data = asking ? null : file.slice(from, Math.min(size, from + part));
      const bytes = data?.size ?? 0;
      const last = asking || from + bytes === size;
      const head = { ...session, name, id, size, meta, offset: asking ? undefined : from, wait: last ? RESULT_WAIT : 0 };
      const expected = Math.ceil(rate ? Math.min(bytes / SLOWEST, (10 * bytes) / rate) : bytes / SLOWEST);
      const startedAt = Date.now();
      let answer;
      try {
        answer = await post(link, head, data, PART_TIMEOUT + expected + head.wait, stop);
      } catch (err) {
        throwIfAborted(stop);
        if (err instanceof UploadStatusError && FATAL_STATUSES.has(err.status)) throw err;
        // a file that has been changed or deleted cannot be read anymore, however often we try
        if (bytes > 0) await file.slice(from, from + 1).arrayBuffer();
        if (err instanceof UploadStatusError && err.status === 413) {
          if (bytes <= 1024) throw err;
          largest = bytes >> 1; // a proxy with its own limit
        }
        part = Math.min(largest, Math.max(MIN_PART, part >> 1));
        offset = undefined;
        await untilAborted(link.pause(failures++), stop);
        continue;
      }
      if (answer.error) throw new RemoteError(answer.error.message, answer.error.data, answer.error.code);
      if ('result' in answer) {
        onProgress?.(size, size);
        return answer.result;
      }
      if (typeof answer.offset !== 'number') { // `retry`
        offset = undefined;
        await untilAborted(link.pause(failures++), stop);
        continue;
      }
      failures = 0;
      if (answer.wait) {
        if (offset === size) await untilAborted(link.pause(0), stop); // it has not even held the request
      } else if (bytes > 0) {
        rate = bytes / Math.max(1, Date.now() - startedAt);
        // carefully: one good moment of a bad network is not a good network
        part = Math.min(largest, Math.max(MIN_PART, Math.min(part * 4, Math.round(rate * PART_TIME))));
      }
      offset = answer.offset;
      onProgress?.(answer.offset, size);
    }
  } catch (err) {
    if (signal?.aborted && !link.signal.aborted) {
      // nobody waits for it: if it does not arrive, the server deletes the upload later
      link.session()
        .then((session) => post(link, { ...session, name, id, size, cancel: true }, null, PART_TIMEOUT, [link.signal]))
        .catch(() => {});
    }
    throw err;
  } finally {
    release?.();
  }
}

/**
 * @param {UploadLink} link
 * @param {object} head
 * @param {Blob | null} data
 * @param {number} timeout
 * @param {AbortSignal[]} stop
 * @returns {Promise<any>}
 */
async function post(link, head, data, timeout, stop) {
  const json = new TextEncoder().encode(JSON.stringify(head));
  const length = new Uint8Array(4);
  new DataView(length.buffer).setUint32(0, json.length);
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeout);
  const request = (async () => {
    const res = await globalThis.fetch(link.url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: new Blob(data ? [length, json, data] : [length, json]),
      signal: ctrl.signal,
      cache: 'no-store',
      credentials: link.credentials,
    });
    if (res.status !== 200) throw new UploadStatusError(res.status);
    return await res.json();
  })();
  try {
    return await untilAborted(request, [...stop, link.network()]);
  } finally {
    clearTimeout(timer);
    ctrl.abort(); // does nothing after a complete response
  }
}

/** @param {AbortSignal[]} signals */
function throwIfAborted(signals) {
  for (const s of signals) if (s.aborted) throw s.reason;
}

/**
 * @template T
 * @param {Promise<T>} promise
 * @param {AbortSignal[]} signals
 * @returns {Promise<T>}
 */
function untilAborted(promise, signals) {
  return new Promise((resolve, reject) => {
    const abort = () => {
      const signal = signals.find((s) => s.aborted);
      if (signal) reject(signal.reason);
    };
    for (const s of signals) s.addEventListener('abort', abort);
    promise.then(resolve, reject).finally(() => {
      for (const s of signals) s.removeEventListener('abort', abort);
    });
    abort();
  });
}
