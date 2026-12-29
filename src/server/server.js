// The dxsocket server: accepts transports, runs the HELLO/WELCOME handshake, owns sessions.

import { createServer } from 'node:http';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { decode } from '../shared/codec.js';
import { CloseCode, LostReason, SUBPROTOCOL, T, WsCode, progressInterval } from '../shared/constants.js';
import { Namespace } from './namespace.js';
import { Session } from './session.js';
import { Socket } from './socket.js';
import { packControl } from './packet.js';
import { acceptUpgrade, checkUpgrade, rejectUpgrade } from './ws/handshake.js';
import { WebSocketConnection } from './ws/connection.js';
import { handleHttp } from './http.js';
import { parseHello } from './hello.js';

/**
 * @typedef {object} CorsOptions
 * @property {string | string[] | boolean | ((origin: string) => boolean)} origin allowed origins
 *   (`true`: any)
 * @property {boolean} [credentials] send Access-Control-Allow-Credentials
 */

/**
 * @typedef {object} ServerOptions
 * @property {string} [path] endpoint path, default "/dxsocket"
 * @property {number} [pingInterval] ms between server PINGs, default 25000
 * @property {number} [pingTimeout] extra ms of silence before a transport is considered dead, default 20000
 * @property {number} [sessionTimeout] ms a session survives without any transport, default 120000
 * @property {number} [connectTimeout] ms to wait for HELLO on a new transport, default 10000
 * @property {number} [middlewareTimeout] ms the middlewares of a new session may take together, then the
 *   client is refused and tries again, default 15000; `Infinity` turns this off
 * @property {number} [maxPayload] max size of one message in bytes, default 1 MiB
 * @property {number} [maxBufferedMessages] per-session outbound buffer limit (unacknowledged
 *   messages), default 10000. Exceeding it ends the session (`buffer overflow`)
 * @property {number} [maxBufferedBytes] per-session outbound buffer limit, default max(16 MiB, 4 × maxPayload)
 * @property {number} [ackDelay] max ms before acknowledging received messages, default 200
 * @property {number} [ackThreshold] acknowledge at once after this many messages, default 64
 * @property {(req: import('node:http').IncomingMessage) => boolean | Promise<boolean>} [allowRequest]
 *   accept or refuse a transport before the handshake (e.g. Origin check)
 * @property {boolean} [destroyUpgrade] destroy upgrade requests for other paths nobody answered, default true
 * @property {number} [destroyUpgradeTimeout] ms, default 1000
 * @property {number} [httpWaitMax] max ms an HTTP request may be held (long poll), default
 *   min(30000, pingInterval)
 * @property {CorsOptions | false} [cors] CORS for the HTTP transport (cross-origin clients), default off
 * @property {(err: unknown, socket: Socket | null, context: string) => void} [onError]
 *   errors thrown by application handlers; default: console.error
 */

const DEFAULTS = {
  path: '/dxsocket',
  pingInterval: 25000,
  pingTimeout: 20000,
  sessionTimeout: 120000,
  connectTimeout: 10000,
  middlewareTimeout: 15000, // less than the client's `timeout`, so that it learns the reason
  maxPayload: 1024 * 1024,
  maxBufferedMessages: 10000,
  maxBufferedBytes: 0,
  ackDelay: 200,
  ackThreshold: 64,
  allowRequest: null,
  destroyUpgrade: true,
  destroyUpgradeTimeout: 1000,
  httpWaitMax: 0,
  cors: false,
  onError: null,
};

/** Remembered reasons of ended sessions, to answer late resume attempts accurately. */
const CLOSED_REASONS_MAX = 10000;

/** @param {number} bytes */
const newId = (bytes) => randomBytes(bytes).toString('base64url');

/**
 * @param {string} a
 * @param {string} b
 */
function safeEqual(a, b) {
  const x = Buffer.from(a);
  const y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}

/**
 * Content of ERROR (PROTOCOL.md §4.3).
 * @typedef {object} Refusal
 * @property {string} message
 * @property {unknown} [data]
 * @property {number} [retryAfter] ms; present when the refusal is temporary
 */

/**
 * @param {any} err given to `next()` by a middleware
 * @returns {Refusal}
 */
function refusal(err) {
  /** @type {Refusal} */
  const r = { message: err?.message ?? String(err) };
  if (err?.data !== undefined) r.data = err.data;
  if (Number.isFinite(err?.retryAfter) && err.retryAfter >= 0) r.retryAfter = err.retryAfter;
  return r;
}

/**
 * State of one WebSocket before and after the handshake.
 * @typedef {object} WsTransport
 * @property {WebSocketConnection} ws
 * @property {import('node:http').IncomingMessage} req
 * @property {'hello' | 'pending' | 'attached' | 'closed'} phase
 * @property {Session | null} session
 * @property {NodeJS.Timeout | null} timer
 */

export class Server {
  /** @type {Required<ServerOptions>} */
  opts;
  /** @type {import('node:http').Server | null} */
  httpServer = null;
  /** The default namespace. */
  sockets;

  /** @type {Map<string, Namespace>} */
  #nsps = new Map();
  /** @type {Map<string, Session>} */
  #sessions = new Map();
  /** @type {Map<string, Promise<void>>} sessions being created with client-generated ids */
  #creating = new Map();
  /** @type {Map<string, { reason: string, at: number }>} */
  #closedReasons = new Map();
  /** @type {Set<WsTransport>} transports that have not completed the handshake */
  #handshaking = new Set();

  /** @type {Set<Session>} */
  #ackQueue = new Set();
  /** @type {NodeJS.Timeout | null} */
  #ackTimer = null;
  /** @type {NodeJS.Timeout | null} */
  #sweepTimer = null;
  #ownsHttpServer = false;
  #closed = false;

  #onUpgrade = (req, socket, head) => {
    this.#handleUpgrade(req, socket, head).catch((err) => {
      this._reportError(err, null, 'upgrade');
      socket.destroy();
    });
  };
  /** @type {(req: import('node:http').IncomingMessage, res: import('node:http').ServerResponse) => void} */
  #onRequest = () => {};
  #restoreRequestListeners = () => {};

  /**
   * @param {import('node:http').Server | number | ServerOptions} [srv]
   * @param {ServerOptions} [opts]
   */
  constructor(srv, opts) {
    if (srv && typeof srv === 'object' && typeof srv.listen !== 'function') {
      opts = /** @type {ServerOptions} */ (srv);
      srv = undefined;
    }
    const o = { ...DEFAULTS, ...opts };
    o.path = '/' + o.path.replace(/^\/+|\/+$/g, '');
    if (!o.maxBufferedBytes) o.maxBufferedBytes = Math.max(16 * 1024 * 1024, 4 * o.maxPayload);
    if (!o.httpWaitMax) o.httpWaitMax = Math.min(30000, o.pingInterval);
    this.opts = /** @type {Required<ServerOptions>} */ (o);
    this.sockets = this.of('/');

    const tick = Math.max(10, Math.min(1000, Math.floor(Math.min(o.pingInterval, o.pingTimeout) / 4)));
    this.#sweepTimer = setInterval(() => this.#sweep(), tick);
    this.#sweepTimer.unref();

    if (typeof srv === 'number' || typeof srv === 'string') this.listen(Number(srv));
    else if (srv) this.attach(srv);
  }

  // ---------------------------------------------------------------- setup

  /**
   * Attaches to an existing HTTP(S) server.
   * @param {import('node:http').Server} srv
   * @returns {this}
   */
  attach(srv) {
    this.httpServer = srv;
    srv.on('upgrade', this.#onUpgrade);
    // Requests to our path are handled here; everything else goes to the listeners that were
    // registered before attach() (e.g. an Express app passed to http.createServer).
    const previous = srv.listeners('request').slice();
    srv.removeAllListeners('request');
    this.#restoreRequestListeners = () => {
      srv.off('request', this.#onRequest);
      for (const l of previous) srv.on('request', l);
    };
    this.#onRequest = (req, res) => {
      if (this.#isOurPath(req.url ?? '')) {
        handleHttp(this, req, res).catch((err) => {
          this._reportError(err, null, 'http');
          if (!res.headersSent) res.writeHead(500).end();
          else res.destroy();
        });
        return;
      }
      for (const l of previous) l.call(srv, req, res);
    };
    srv.on('request', this.#onRequest);
    return this;
  }

  /**
   * Creates an HTTP server listening on `port` and attaches to it.
   * @param {number} port
   * @returns {this}
   */
  listen(port) {
    const srv = createServer((req, res) => {
      res.writeHead(404).end();
    });
    this.#ownsHttpServer = true;
    this.attach(srv);
    srv.listen(port);
    return this;
  }

  /**
   * Returns (creating if needed) a namespace.
   * @param {string} name
   * @returns {Namespace}
   */
  of(name) {
    if (!name.startsWith('/')) name = '/' + name;
    let nsp = this.#nsps.get(name);
    if (!nsp) {
      nsp = new Namespace(this, name);
      this.#nsps.set(name, nsp);
    }
    return nsp;
  }

  /**
   * Terminates every session (clients get CLOSE "server shutting down" and reconnect later),
   * stops timers and closes the HTTP server.
   * @param {(err?: Error) => void} [cb]
   */
  close(cb) {
    if (!this.#closed) {
      this.#closed = true;
      for (const session of [...this.#sessions.values()]) {
        session.terminate(CloseCode.SHUTDOWN, 'server shutting down');
      }
      for (const t of this.#handshaking) t.ws.close(WsCode.GOING_AWAY, 'server shutting down');
      if (this.#sweepTimer) clearInterval(this.#sweepTimer);
      if (this.#ackTimer) clearTimeout(this.#ackTimer);
      this.httpServer?.off('upgrade', this.#onUpgrade);
      this.#restoreRequestListeners();
    }
    if (this.httpServer) {
      this.httpServer.close(cb);
      this.httpServer.closeAllConnections?.();
    } else if (cb) {
      queueMicrotask(() => cb());
    }
  }

  // ---------------------------------------------------------------- default namespace shortcuts

  on(event, fn) {
    this.sockets.on(event, fn);
    return this;
  }

  once(event, fn) {
    this.sockets.once(event, fn);
    return this;
  }

  off(event, fn) {
    this.sockets.off(event, fn);
    return this;
  }

  use(fn) {
    this.sockets.use(fn);
    return this;
  }

  handle(name, fn) {
    this.sockets.handle(name, fn);
    return this;
  }

  unhandle(name) {
    this.sockets.unhandle(name);
    return this;
  }

  handleUpload(name, opts, fn) {
    this.sockets.handleUpload(name, opts, fn);
    return this;
  }

  emit(event, ...args) {
    return this.sockets.emit(event, ...args);
  }

  send(...args) {
    return this.sockets.send(...args);
  }

  to(rooms) {
    return this.sockets.to(rooms);
  }

  in(rooms) {
    return this.sockets.in(rooms);
  }

  except(rooms) {
    return this.sockets.except(rooms);
  }

  get volatile() {
    return this.sockets.volatile;
  }

  get local() {
    return this.sockets.local;
  }

  fetchSockets() {
    return this.sockets.fetchSockets();
  }

  socketsJoin(rooms) {
    this.sockets.socketsJoin(rooms);
  }

  socketsLeave(rooms) {
    this.sockets.socketsLeave(rooms);
  }

  disconnectSockets() {
    this.sockets.disconnectSockets();
  }

  // ---------------------------------------------------------------- transports

  /** @internal */
  _isClosed() {
    return this.#closed;
  }

  #isOurPath(url) {
    const q = url.indexOf('?');
    let path = q === -1 ? url : url.slice(0, q);
    if (path.length > 1 && path.endsWith('/')) path = path.slice(0, -1);
    return path === this.opts.path;
  }

  /**
   * @param {import('node:http').IncomingMessage} req
   * @param {import('node:net').Socket} socket
   * @param {Buffer} head
   */
  async #handleUpgrade(req, socket, head) {
    if (!this.#isOurPath(req.url ?? '')) {
      if (this.opts.destroyUpgrade) {
        setTimeout(() => {
          if (socket.writable && socket.bytesWritten <= 0) socket.destroy();
        }, this.opts.destroyUpgradeTimeout).unref();
      }
      return;
    }
    socket.on('error', () => {});
    if (this.#closed) return rejectUpgrade(socket, 503);
    const key = checkUpgrade(req, SUBPROTOCOL);
    if (!key) return rejectUpgrade(socket, 400, `expected a WebSocket upgrade with subprotocol ${SUBPROTOCOL}`);
    if (this.opts.allowRequest) {
      let allowed = false;
      try {
        allowed = await this.opts.allowRequest(req);
      } catch {
        allowed = false;
      }
      if (!allowed) return rejectUpgrade(socket, 403);
      if (socket.destroyed) return;
    }
    acceptUpgrade(socket, key, SUBPROTOCOL);

    /** @type {WsTransport} */
    const t = { ws: /** @type {any} */ (null), req, phase: 'hello', session: null, timer: null };
    t.ws = new WebSocketConnection(socket, head, {
      maxPayload: this.opts.maxPayload,
      progressInterval: progressInterval(this.opts.pingInterval, this.opts.pingTimeout),
    }, {
      onMessage: (data, binary) => this.#onWsMessage(t, data, binary),
      onClose: (code) => this.#onWsClose(t, code),
      onProgress: () => t.session?.progress(t.ws),
    });
    this.#handshaking.add(t);
    t.timer = setTimeout(() => {
      if (t.phase === 'hello') t.ws.close(WsCode.POLICY, 'HELLO timeout');
    }, this.opts.connectTimeout);
    t.timer.unref();
  }

  /**
   * @param {WsTransport} t
   * @param {Buffer} data
   * @param {boolean} binary
   */
  #onWsMessage(t, data, binary) {
    let msg;
    try {
      msg = decode(binary ? data : data.toString('utf8'), (b) =>
        Buffer.from(b.buffer, b.byteOffset, b.byteLength));
    } catch (err) {
      if (t.session) t.session.protocolError(err.message);
      else t.ws.close(WsCode.PROTOCOL_ERROR, 'malformed message');
      return;
    }
    if (t.phase === 'attached') {
      t.session?.receive(msg, t.ws);
      return;
    }
    if (t.phase !== 'hello' || msg[0] !== T.HELLO) {
      t.ws.close(WsCode.PROTOCOL_ERROR, 'expected HELLO');
      return;
    }
    t.phase = 'pending';
    if (t.timer) clearTimeout(t.timer);
    this.#onHello(t, /** @type {Record<string, unknown>} */ (msg[1])).catch((err) => {
      this._reportError(err, null, 'handshake');
      t.ws.close(WsCode.INTERNAL, 'internal error');
    });
  }

  /** @param {WsTransport} t */
  #onWsClose(t, code) {
    if (t.timer) clearTimeout(t.timer);
    this.#handshaking.delete(t);
    const prev = t.phase;
    t.phase = 'closed';
    if (prev === 'attached' && t.session) {
      if (code === WsCode.TOO_BIG) {
        // Resending the message after a resume would fail again forever (PROTOCOL.md §9).
        t.session.terminate(null, 'message too large');
        return;
      }
      t.session.detach(t.ws, code === WsCode.ABNORMAL ? 'transport error' : 'transport close');
    }
  }

  /**
   * @param {WsTransport} t
   * @param {Record<string, unknown>} raw
   */
  async #onHello(t, raw) {
    /** @type {import('./hello.js').Hello} */
    let h;
    try {
      h = parseHello(raw);
    } catch (err) {
      this.#refuse(t, { message: err.message });
      return;
    }
    const r = await this._establish(h, t.req, () => t.phase === 'pending');
    if (!r) return;
    if ('refused' in r) {
      this.#refuse(t, r.refused);
      return;
    }
    const { session, resumed, reason, isNew } = r;
    this.#bind(t, session);
    session.socket.conn = this._connInfo(t.req, 'websocket');
    session.attach(t.ws, isNew ? 0 : h.ack, h.fragments, resumed, reason);
    if (isNew) session.nsp._onConnection(session.socket);
  }

  /**
   * Finds, resumes or creates the session named by a HELLO (PROTOCOL.md §5.1). A new session is
   * registered and active, but "connection" is not emitted yet: the caller does it once the
   * transport is ready.
   * @internal
   * @param {import('./hello.js').Hello} h
   * @param {import('node:http').IncomingMessage} req
   * @param {() => boolean} alive whether the transport is still there
   * @param {boolean} [mayCreate] false: a failed resume (no `create`) returns `{ gone: true }`
   *   instead of creating a new session (closing HTTP batches)
   * @returns {Promise<null | { refused: Refusal } | { gone: true } |
   *   { session: Session, resumed: boolean, reason?: string, isNew: boolean }>}
   */
  async _establish(h, req, alive, mayCreate = true) {
    const nsp = this.#nsps.get(h.ns);
    if (!nsp) return { refused: { message: 'Invalid namespace' } };

    if (h.sid) {
      // A loop: when a creation fails, the first of the waiting HELLOs starts another one, and the
      // rest have to wait for that too, or they would create several sessions with one sid.
      let creating;
      while ((creating = this.#creating.get(h.sid))) await creating;
    }
    if (!alive() || this.#closed) return null;

    /** @type {string | undefined} */
    let reason;
    let session = h.sid ? this.#sessions.get(h.sid) : undefined;
    if (session) {
      if (!safeEqual(session.token, /** @type {string} */ (h.token)) || session.nsp !== nsp ||
          h.ack > session.outSeq) {
        session = undefined;
        reason = LostReason.MISMATCH;
      }
    } else if (h.sid && !h.create) {
      reason = this.#closedReasons.get(h.sid)?.reason ?? LostReason.UNKNOWN;
    }
    if (session) return { session, resumed: true, isNew: false };
    // a closing HTTP batch never creates a session (PROTOCOL.md §3.3)
    if (!mayCreate && !h.create) return { gone: true };

    const clientIds = h.sid !== null && h.create && !reason;
    const sid = clientIds ? /** @type {string} */ (h.sid) : newId(16);
    const token = clientIds ? /** @type {string} */ (h.token) : newId(18);
    let done = () => {};
    if (clientIds) this.#creating.set(sid, new Promise((r) => (done = r)));
    let created = false;
    try {
      // the public id is never the client's choice: it is also a room name (PROTOCOL.md §5.3)
      session = new Session(this, nsp, newId(16), sid, token);
      const socket = new Socket(nsp, session, this.#handshake(req, h.auth), this._connInfo(req, 'websocket'));
      session.socket = socket;
      try {
        await nsp._runMiddlewares(socket);
      } catch (err) {
        return { refused: refusal(err) };
      }
      if (session.closed) {
        const [code, why] = session.closeInfo ?? [CloseCode.NORMAL, ''];
        // by a middleware, or by us (its buffer overflowed meanwhile), which is worth another try
        return { refused: code === CloseCode.NORMAL ? { message: 'disconnected' } : { message: why, retryAfter: 0 } };
      }
      if (!alive() || this.#closed) return null;
      this.#sessions.set(sid, session);
      nsp._add(socket);
      session.activateNew();
      created = true;
      return { session, resumed: false, reason, isNew: true };
    } finally {
      if (!created) session?.discard();
      if (clientIds) {
        this.#creating.delete(sid);
        done();
      }
    }
  }

  /**
   * @internal
   * @param {string} sid
   * @param {string} token
   * @returns {Session | null}
   */
  _findSession(sid, token) {
    const session = this.#sessions.get(sid);
    return session && safeEqual(session.token, token) ? session : null;
  }

  /**
   * @param {WsTransport} t
   * @param {Session} session
   */
  #bind(t, session) {
    t.session = session;
    t.phase = 'attached';
    this.#handshaking.delete(t);
  }

  /**
   * Sends ERROR and closes the transport.
   * @param {WsTransport} t
   * @param {Refusal} refused
   */
  #refuse(t, refused) {
    const pkt = packControl([T.ERROR, refused]);
    t.ws.send(pkt.binary, pkt.parts, pkt.size);
    t.ws.close(WsCode.REFUSED, 'refused');
  }

  /** @param {import('node:http').IncomingMessage} req */
  #handshake(req, auth) {
    const url = req.url ?? '/';
    const q = url.indexOf('?');
    const query = q === -1 ? {} : Object.fromEntries(new URLSearchParams(url.slice(q + 1)));
    const now = Date.now();
    return {
      headers: req.headers,
      address: req.socket.remoteAddress ?? '',
      query,
      auth: auth ?? {},
      time: new Date(now).toString(),
      issued: now,
      url,
      secure: Boolean(/** @type {any} */ (req.socket).encrypted),
    };
  }

  /**
   * @internal
   * @param {import('node:http').IncomingMessage} req
   * @param {'websocket' | 'http'} transport
   */
  _connInfo(req, transport) {
    return { transport, address: req.socket.remoteAddress ?? '', headers: req.headers };
  }

  // ---------------------------------------------------------------- internal

  /**
   * Schedules an ACK for a session (batched for all sessions).
   * @internal
   * @param {Session} session
   */
  _queueAck(session) {
    this.#ackQueue.add(session);
    if (this.#ackTimer) return;
    this.#ackTimer = setTimeout(() => {
      this.#ackTimer = null;
      const queue = this.#ackQueue;
      this.#ackQueue = new Set();
      for (const s of queue) s.flushAck();
    }, this.opts.ackDelay);
    this.#ackTimer.unref();
  }

  /**
   * Called by a session when it ends.
   * @internal
   * @param {Session} session
   * @param {string} [reason]
   */
  _forget(session, reason) {
    if (this.#sessions.get(session.sid) === session) this.#sessions.delete(session.sid);
    this.#ackQueue.delete(session);
    if (reason) {
      if (this.#closedReasons.size >= CLOSED_REASONS_MAX) {
        this.#closedReasons.delete(this.#closedReasons.keys().next().value);
      }
      this.#closedReasons.set(session.sid, { reason, at: Date.now() });
    }
  }

  /**
   * @internal
   * @param {unknown} err
   * @param {Socket | null} socket
   * @param {string} context
   */
  _reportError(err, socket, context) {
    if (this.opts.onError) {
      try {
        this.opts.onError(err, socket, context);
      } catch {
        // never let the error reporter break the server
      }
      return;
    }
    console.error(`[dxsocket] error in ${context}${socket ? ` (socket ${socket.id})` : ''}:`, err);
  }

  #sweep() {
    const now = Date.now();
    for (const session of this.#sessions.values()) session.tick(now);
    const keep = this.opts.sessionTimeout * 2;
    for (const [sid, r] of this.#closedReasons) {
      if (now - r.at <= keep) break;
      this.#closedReasons.delete(sid);
    }
  }
}
