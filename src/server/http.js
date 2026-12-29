// HTTP transport (PROTOCOL.md §3.3): `POST <path>?v=1` with a batch of messages, answered with
// WELCOME and the session's pending outbound messages. Covers both plain request/response
// round trips (while a WebSocket is not available) and long polling.

import { isUtf8 } from 'node:buffer';
import { decodeBatch } from '../shared/codec.js';
import { HTTP_BODY_OVERHEAD, T } from '../shared/constants.js';
import { ProtocolError } from '../shared/errors.js';
import { parseHello } from './hello.js';
import { packControl } from './packet.js';
import { handleUploadRequest } from './upload.js';

/** Message types a client may put in a batch after HELLO. */
const ALLOWED = new Set([T.EVENT, T.REQUEST, T.REPLY, T.FAIL, T.VOLATILE, T.ACK, T.CLOSE]);

/** How long answers wait for those of the other requests of their batch, ms (PROTOCOL.md §3.3). */
const PARTIAL_DELAY = 10;

const VERSION_RE = /[?&]v=1(?:&|$)/;
const UPLOAD_RE = /[?&]upload=1(?:&|$)/;

/**
 * @param {import('./server.js').Server} server
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 */
export async function handleHttp(server, req, res) {
  const opts = server.opts;
  if (applyCors(opts.cors, req, res)) return;
  if (req.method !== 'POST') return plain(res, 405, 'expected POST');
  if (!VERSION_RE.test(req.url ?? '')) return plain(res, 400, 'unsupported protocol version');
  if (server._isClosed()) return plain(res, 503, 'server shutting down');
  if (opts.allowRequest) {
    let allowed = false;
    try {
      allowed = await opts.allowRequest(req);
    } catch {
      allowed = false;
    }
    if (!allowed) return plain(res, 403, 'forbidden');
  }
  if (UPLOAD_RE.test(req.url ?? '')) return handleUploadRequest(server, req, res);

  let gone = false;
  res.once('close', () => {
    if (!res.writableFinished) gone = true;
  });

  const body = await readBody(req, opts.maxPayload + HTTP_BODY_OVERHEAD);
  if (body === undefined) return;
  if (body === null) return plain(res, 413, 'payload too large');

  /** @type {unknown[][]} */
  let msgs;
  /** @type {import('./hello.js').Hello} */
  let h;
  try {
    const binary = (req.headers['content-type'] ?? '').toLowerCase().startsWith('application/octet-stream');
    if (!binary && !isUtf8(body)) throw new ProtocolError('invalid UTF-8');
    msgs = decodeBatch(binary ? body : body.toString('utf8'), (b) =>
      Buffer.from(b.buffer, b.byteOffset, b.byteLength));
    if (msgs.length === 0 || msgs[0][0] !== T.HELLO) throw new ProtocolError('batch must start with HELLO');
    for (let i = 1; i < msgs.length; i++) {
      if (!ALLOWED.has(/** @type {number} */ (msgs[i][0]))) {
        throw new ProtocolError(`message type ${msgs[i][0]} is not allowed in a batch`);
      }
    }
    h = parseHello(/** @type {Record<string, unknown>} */ (msgs[0][1]));
  } catch (err) {
    return plain(res, 400, err instanceof ProtocolError ? err.message : 'bad request');
  }

  const closing = msgs.some((m) => m[0] === T.CLOSE);
  const r = await server._establish(h, req, () => !gone, !closing);
  if (!r) {
    if (!gone) plain(res, 503, 'server shutting down');
    return;
  }
  if ('gone' in r) {
    // a closing batch for a session that no longer exists: nothing to do (PROTOCOL.md §3.3)
    res.writeHead(204).end();
    return;
  }
  if ('refused' in r) {
    sendBatch(res, [packControl([T.ERROR, r.refused])]);
    return;
  }

  const { session, resumed, reason, isNew } = r;
  let answering = false;
  /** Tells the polls held meanwhile that this response is about to carry the outbound messages. */
  const answer = () => {
    if (!answering) session.httpAnswering++;
    answering = true;
  };
  session.httpBegin();
  try {
    if (!session.ws) session.socket.conn = server._connInfo(req, 'http');
    if (isNew) session.nsp._onConnection(session.socket);
    else session.ackFromHello(h.ack);

    /** @type {number[]} */
    const requests = [];
    // After a failed resume the batch's seqs belong to the lost session: the client
    // re-sequences and resends them (PROTOCOL.md §3.3).
    const usable = !reason;
    const batch = { size: body.length, held: 0, dropped: false };
    for (let i = 1; usable && i < msgs.length && !session.closed; i++) {
      const m = msgs[i];
      if (m[0] === T.REQUEST) requests.push(/** @type {number} */ (m[1]));
      session.receiveHttp(m, batch);
    }

    // The ack of a lost session says nothing about the new one, and the client has to learn about
    // the loss at once. The same goes for dropped messages: it cannot resend them before the response.
    const ack = isNew ? 0 : h.ack;
    const wait = reason || batch.dropped ? 0 : Math.min(h.wait, opts.httpWaitMax);
    await hold(session, ack, requests, wait, () => gone, res, answer);
    if (gone) return;

    const welcome = session.welcome(resumed, reason);
    /** @type {import('./packet.js').Packet[]} */
    let packets = [];
    if (!session.closed) {
      const out = session.outboundAfter(ack, opts.maxPayload);
      packets = out.packets;
      if (out.more) welcome.more = true;
      else session.httpSent(res);
    }
    const list = [packControl([T.WELCOME, welcome]), ...packets];
    if (session.closed && session.closeInfo) list.push(packControl([T.CLOSE, ...session.closeInfo]));
    sendBatch(res, list);
  } finally {
    if (answering) session.httpAnswered();
    session.httpEnd();
  }
}

/**
 * Waits until the response can be sent (PROTOCOL.md §3.3 "When the server responds").
 * @param {import('./session.js').Session} session
 * @param {number} ack HELLO.ack
 * @param {number[]} requests seqs of the REQUESTs in this batch
 * @param {number} wait ms
 * @param {() => boolean} gone
 * @param {import('node:http').ServerResponse} res
 * @param {() => void} answer called once the response is going to be sent within PARTIAL_DELAY
 * @returns {Promise<void>}
 */
function hold(session, ack, requests, wait, gone, res, answer) {
  const answered = (s) => session.isAnswered(s);
  const ready = () => session.closed || (requests.length > 0
    ? requests.every(answered)
    : session.hasOutboundAfter(ack));
  return new Promise((resolve) => {
    // setImmediate coalesces messages produced in the same tick
    if (wait <= 0 || ready()) {
      answer();
      setImmediate(resolve);
      return;
    }
    let done = false;
    /** @type {NodeJS.Timeout | undefined} */
    let partial;
    /** @type {NodeJS.Immediate | null} */
    let deciding = null;
    /** @type {NodeJS.Timeout | undefined} */
    let recheck;
    const check = () => {
      if (done) return;
      if (requests.length === 0 && !session.closed) {
        // after the batches that the same change completes: they may carry the messages
        if (ready()) deciding ??= setImmediate(decide);
      } else if (ready()) {
        finish();
      } else if (!partial && requests.some(answered)) {
        answer();
        partial = setTimeout(finish, PARTIAL_DELAY);
      }
    };
    /** For a long poll: answers unless another response takes care of the messages. */
    const decide = () => {
      deciding = null;
      if (done || !ready()) return;
      const ms = session.httpCoveredFor();
      clearTimeout(recheck);
      if (ms <= 0) finish();
      else if (ms !== Infinity) recheck = setTimeout(check, ms);
    };
    const finish = () => {
      if (done) return;
      done = true;
      answer();
      off();
      clearTimeout(timer);
      clearTimeout(partial);
      clearTimeout(recheck);
      res.off('close', finish);
      setImmediate(resolve);
    };
    const off = session.onHttpProgress(check);
    const timer = setTimeout(finish, wait);
    res.on('close', finish);
    if (gone()) finish();
    else check();
  });
}

/**
 * Writes a batch response: a JSON array when all packets are text, binary records otherwise.
 * @param {import('node:http').ServerResponse} res
 * @param {import('./packet.js').Packet[]} packets
 */
function sendBatch(res, packets) {
  const binary = packets.some((p) => p.binary);
  /** @type {Buffer[]} */
  const chunks = [];
  if (!binary) {
    chunks.push(Buffer.from('['));
    packets.forEach((p, i) => {
      if (i > 0) chunks.push(Buffer.from(','));
      chunks.push(...p.parts);
    });
    chunks.push(Buffer.from(']'));
  } else {
    for (const p of packets) {
      const head = Buffer.allocUnsafe(5);
      head[0] = p.binary ? 0x01 : 0x00;
      head.writeUInt32BE(p.size, 1);
      chunks.push(head, ...p.parts);
    }
  }
  const body = Buffer.concat(chunks);
  res.writeHead(200, {
    'Content-Type': binary ? 'application/octet-stream' : 'text/plain; charset=UTF-8',
    'Content-Length': body.length,
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

/**
 * @param {import('node:http').ServerResponse} res
 * @param {number} status
 * @param {string} [message]
 */
function plain(res, status, message = '') {
  if (res.headersSent) return;
  const headers = { 'Content-Type': 'text/plain; charset=UTF-8', 'Content-Length': Buffer.byteLength(message) };
  if (status === 413) headers.Connection = 'close';
  res.writeHead(status, headers);
  res.end(message);
}

/**
 * Reads the request body. Resolves with `null` when it exceeds `limit`, `undefined` when the
 * request was aborted.
 * @param {import('node:http').IncomingMessage} req
 * @param {number} limit
 * @returns {Promise<Buffer | null | undefined>}
 */
function readBody(req, limit) {
  return new Promise((resolve) => {
    const declared = Number(req.headers['content-length']);
    if (declared > limit) {
      req.resume();
      resolve(null);
      return;
    }
    /** @type {Buffer[]} */
    const chunks = [];
    let size = 0;
    let done = false;
    req.on('data', (c) => {
      if (done) return;
      size += c.length;
      if (size > limit) {
        done = true;
        chunks.length = 0;
        resolve(null);
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (!done) {
        done = true;
        resolve(Buffer.concat(chunks, size));
      }
    });
    req.on('error', () => {
      if (!done) {
        done = true;
        resolve(undefined);
      }
    });
    req.on('close', () => {
      if (!done) {
        done = true;
        resolve(undefined);
      }
    });
  });
}

/**
 * Sets CORS headers; answers preflight requests.
 * @param {import('./server.js').CorsOptions | false} cors
 * @param {import('node:http').IncomingMessage} req
 * @param {import('node:http').ServerResponse} res
 * @returns {boolean} true when the request has been answered
 */
function applyCors(cors, req, res) {
  if (!cors) return false;
  const origin = req.headers.origin;
  if (typeof origin === 'string' && originAllowed(cors.origin, origin)) {
    res.setHeader('Access-Control-Allow-Origin', origin);
    res.setHeader('Vary', 'Origin');
    if (cors.credentials) res.setHeader('Access-Control-Allow-Credentials', 'true');
  }
  if (req.method !== 'OPTIONS') return false;
  res.writeHead(204, {
    'Access-Control-Allow-Methods': 'POST',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Access-Control-Max-Age': '86400',
  });
  res.end();
  return true;
}

/**
 * @param {import('./server.js').CorsOptions['origin']} allowed
 * @param {string} origin
 */
function originAllowed(allowed, origin) {
  if (allowed === true) return true;
  if (typeof allowed === 'string') return allowed === origin;
  if (Array.isArray(allowed)) return allowed.includes(origin);
  if (typeof allowed === 'function') return Boolean(allowed(origin));
  return false;
}
