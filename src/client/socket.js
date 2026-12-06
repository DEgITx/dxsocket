// dxsocket client (browser and Node ≥ 22). Web-standard APIs only.
// Implements PROTOCOL.md §5.2, §6, §7, §8 over WebSocket.

import { Emitter } from '../shared/emitter.js';
import { byteLength, decode, encodeWithTail, prepareTail } from '../shared/codec.js';
import { CloseCode, FailCode, RESERVED_EVENTS, SUBPROTOCOL, T, WsCode } from '../shared/constants.js';
import { RemoteError, SessionLostError, TimeoutError } from '../shared/errors.js';

const emitLocal = Emitter.prototype.emit;

/**
 * @typedef {object} ClientOptions
 * @property {string} [path] server endpoint path, default "/dxsocket"
 * @property {unknown | (() => unknown | Promise<unknown>) | ((cb: (auth: unknown) => void) => void)} [auth]
 *   sent in HELLO.auth on every connection attempt; a function is called each time
 * @property {Record<string, string>} [query] extra query parameters of the WebSocket URL
 * @property {boolean} [autoConnect] connect immediately, default true
 * @property {boolean} [reconnection] default true
 * @property {number} [reconnectionAttempts] default Infinity
 * @property {number} [reconnectionDelay] base backoff delay, ms, default 1000
 * @property {number} [reconnectionDelayMax] ms, default 5000
 * @property {number} [randomizationFactor] backoff jitter 0..1, default 0.5
 * @property {number} [timeout] ms to get WELCOME on a new transport, default 20000
 * @property {number} [probeTimeout] ms to wait for any message after a liveness probe, default 3000
 * @property {number} [ackDelay] max ms before acknowledging received messages, default 200
 * @property {number} [ackThreshold] acknowledge at once after this many messages, default 64
 * @property {number} [maxBufferedMessages] outbound buffer limit, default 10000
 * @property {number} [maxBufferedBytes] outbound buffer limit, default 64 MiB
 * @property {boolean} [resendUnacked] after a session loss, resend messages that were sent but
 *   not acknowledged (at-least-once; may duplicate). Default false: they are dropped.
 * @property {(lost: { event: string, args: unknown[] }[]) => void} [onDrop] called with the events
 *   dropped after a session loss (dropped requests reject with SessionLostError instead)
 * @property {boolean} [lifecycle] listen to page visibility/online/pageshow/pagehide events,
 *   default true (browsers only)
 * @property {typeof WebSocket} [WebSocket] WebSocket implementation, default globalThis.WebSocket
 */

const DEFAULTS = {
  path: '/dxsocket',
  auth: undefined,
  query: undefined,
  autoConnect: true,
  reconnection: true,
  reconnectionAttempts: Infinity,
  reconnectionDelay: 1000,
  reconnectionDelayMax: 5000,
  randomizationFactor: 0.5,
  timeout: 20000,
  probeTimeout: 3000,
  ackDelay: 200,
  ackThreshold: 64,
  maxBufferedMessages: 10000,
  maxBufferedBytes: 64 * 1024 * 1024,
  resendUnacked: false,
  onDrop: undefined,
  lifecycle: true,
  WebSocket: undefined,
};

/** Generates a sid/token: 128 random bits, base64url (PROTOCOL.md §5.3). */
function newId() {
  const bytes = globalThis.crypto.getRandomValues(new Uint8Array(16));
  let s = '';
  for (const b of bytes) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

/**
 * @typedef {object} OutEntry an outbound reliable message
 * @property {number} seq
 * @property {number} type
 * @property {import('../shared/codec.js').Tail} tail
 * @property {string | Uint8Array} data
 * @property {number} size
 * @property {boolean} sent transmitted at least once in the current session
 * @property {string} [event]
 * @property {unknown[]} [args]
 */

/**
 * @typedef {object} Pending
 * @property {number} seq
 * @property {(err: Error | null, args?: unknown[]) => void} cb
 * @property {ReturnType<typeof setTimeout> | null} timer
 */

export class Socket extends Emitter {
  /** Session id, set after the first WELCOME. @type {string | undefined} */
  id = undefined;
  /** Whether a transport is open and the handshake is done. */
  connected = false;
  /** Whether the last `connect` restored the previous session (state on the server preserved). */
  recovered = false;
  /** Namespace. */
  nsp;

  /** @type {Required<ClientOptions>} */
  #opts;
  #url;
  #active = false;

  /** @type {WebSocket | null} */
  #ws = null;
  #welcomed = false;

  // session
  /** @type {string | null} */
  #sid = null;
  /** @type {string | null} */
  #token = null;
  #create = true;
  #established = false;
  #outSeq = 0;
  /** @type {OutEntry[]} */
  #out = [];
  #outHead = 0;
  #outBytes = 0;
  #inSeq = 0;
  #unacked = 0;
  /** @type {Map<number, Pending>} */
  #pending = new Map();

  // server parameters (from WELCOME)
  #pingInterval = 25000;
  #pingTimeout = 20000;
  #maxPayload = Infinity;

  // timers
  #lastRecvAt = 0;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #ackTimer = null;
  /** @type {ReturnType<typeof setInterval> | null} */
  #liveTimer = null;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #probeTimer = null;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #reconnectTimer = null;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #connectTimer = null;
  #attempts = 0;
  #frozen = false;
  #listening = false;

  // API state
  /** @type {Function[]} */
  #any = [];
  /** @type {Map<string, Function>} */
  #handlers = new Map();
  #flagTimeout = 0;
  #flagVolatile = false;

  /**
   * @param {string} url WebSocket URL of the endpoint (ws:// or wss://, path included)
   * @param {string} nsp namespace
   * @param {ClientOptions} [opts]
   */
  constructor(url, nsp, opts = {}) {
    super();
    this.#opts = /** @type {Required<ClientOptions>} */ ({ ...DEFAULTS, ...opts });
    this.#url = url;
    this.nsp = nsp;
    if (this.#opts.autoConnect) this.connect();
  }

  /** Whether the socket is connected or trying to (re)connect. */
  get active() {
    return this.#active;
  }

  get disconnected() {
    return !this.connected;
  }

  /** @returns {'websocket' | null} */
  get transport() {
    return this.connected ? 'websocket' : null;
  }

  // ---------------------------------------------------------------- connection

  /**
   * Starts connecting (no-op when already active).
   * @returns {this}
   */
  connect() {
    if (this.#active) return this;
    this.#active = true;
    this.#attempts = 0;
    this.#listen(true);
    this.#open();
    return this;
  }

  /** socket.io alias of `connect`. */
  open() {
    return this.connect();
  }

  /**
   * Ends the session: the server is told (CLOSE), buffered messages are discarded, pending
   * requests fail with SessionLostError. A later `connect()` starts a new session.
   * @returns {this}
   */
  disconnect() {
    const wasConnected = this.connected;
    if (this.#ws && this.#welcomed) this.#rawSend([T.CLOSE, CloseCode.NORMAL, '']);
    this.#active = false;
    this.#listen(false);
    this.#clearReconnect();
    this.#dropTransport(WsCode.NORMAL);
    this.#endSession();
    if (wasConnected) this.#lifecycle('disconnect', 'io client disconnect');
    return this;
  }

  /** socket.io alias of `disconnect`. */
  close() {
    return this.disconnect();
  }

  /**
   * Checks the connection now: if it is open, sends PING and reconnects immediately unless
   * something arrives within `probeTimeout`; if it is down, reconnects immediately.
   * Called automatically on page visibility/online/pageshow events; native wrappers can call it
   * when the app returns to the foreground or the network changes.
   */
  probe() {
    if (!this.#active || this.#frozen) return;
    if (!this.#ws) {
      this.#clearReconnect();
      this.#open();
      return;
    }
    if (!this.#welcomed || this.#probeTimer) return;
    const since = Date.now();
    this.#rawSend([T.PING, this.#inSeq]);
    this.#unacked = 0;
    this.#probeTimer = setTimeout(() => {
      this.#probeTimer = null;
      if (this.#lastRecvAt < since) this.#transportLost('ping timeout', true);
    }, this.#opts.probeTimeout);
  }

  #open() {
    this.#clearReconnect();
    const WS = this.#opts.WebSocket ?? globalThis.WebSocket;
    if (!WS) throw new Error('dxsocket: no WebSocket implementation available');
    if (!this.#sid) {
      this.#sid = newId();
      this.#token = newId();
      this.#create = true;
    }
    /** @type {WebSocket} */
    let ws;
    try {
      ws = new WS(this.#url, SUBPROTOCOL);
    } catch (err) {
      this.#lifecycle('connect_error', err);
      this.#scheduleReconnect(false);
      return;
    }
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;
    this.#welcomed = false;
    this.#connectTimer = setTimeout(() => {
      if (this.#ws === ws && !this.#welcomed) this.#transportLost('timeout', false);
    }, this.#opts.timeout);

    ws.onmessage = (e) => {
      if (this.#ws === ws) this.#onData(e.data);
    };
    ws.onclose = (e) => {
      if (this.#ws === ws) this.#transportLost(e.code === WsCode.REPLACED ? 'transport replaced' : 'transport close', false);
    };
    ws.onerror = () => {};
    ws.onopen = async () => {
      let auth;
      try {
        auth = await this.#resolveAuth();
      } catch (err) {
        if (this.#ws !== ws) return;
        this.#lifecycle('connect_error', err);
        this.#transportLost('auth error', false);
        return;
      }
      if (this.#ws !== ws || ws.readyState !== 1) return;
      /** @type {Record<string, unknown>} */
      const hello = { ns: this.nsp, sid: this.#sid, token: this.#token, ack: this.#inSeq };
      if (this.#create) hello.create = true;
      if (auth !== undefined) hello.auth = auth;
      ws.send(JSON.stringify([T.HELLO, hello]));
    };
  }

  #resolveAuth() {
    const auth = this.#opts.auth;
    if (typeof auth !== 'function') return Promise.resolve(auth);
    if (auth.length >= 1) return new Promise((resolve) => auth(resolve));
    return Promise.resolve(auth());
  }

  /**
   * Closes the current transport without waiting for the closing handshake.
   * @param {number} code
   */
  #dropTransport(code) {
    const ws = this.#ws;
    if (!ws) return;
    this.#ws = null;
    this.#welcomed = false;
    ws.onmessage = ws.onclose = ws.onopen = null;
    try {
      ws.close(code);
    } catch {
      // CONNECTING sockets may throw in some implementations
    }
    this.#stopTimers();
  }

  #stopTimers() {
    if (this.#connectTimer) clearTimeout(this.#connectTimer);
    if (this.#liveTimer) clearInterval(this.#liveTimer);
    if (this.#probeTimer) clearTimeout(this.#probeTimer);
    if (this.#ackTimer) clearTimeout(this.#ackTimer);
    this.#connectTimer = this.#liveTimer = this.#probeTimer = this.#ackTimer = null;
  }

  /**
   * The transport is gone (closed, dead or failed): report and reconnect.
   * @param {string} reason
   * @param {boolean} immediate reconnect without backoff
   */
  #transportLost(reason, immediate) {
    const wasConnected = this.connected;
    this.#dropTransport(reason === 'ping timeout' ? WsCode.HEARTBEAT : WsCode.NORMAL);
    this.connected = false;
    if (wasConnected) this.#lifecycle('disconnect', reason);
    else if (this.#active) this.#lifecycle('connect_error', new Error(`connection failed: ${reason}`));
    if (this.#active) this.#scheduleReconnect(immediate || wasConnected && reason === 'transport replaced');
  }

  #scheduleReconnect(immediate) {
    this.#clearReconnect();
    if (!this.#active || this.#frozen) return;
    if (!this.#opts.reconnection || this.#attempts >= this.#opts.reconnectionAttempts) {
      this.#active = false;
      this.#listen(false);
      return;
    }
    const o = this.#opts;
    const n = this.#attempts++;
    const delay = immediate
      ? 0
      : Math.min(o.reconnectionDelayMax, o.reconnectionDelay * 2 ** n) *
        (1 - Math.random() * o.randomizationFactor);
    this.#reconnectTimer = setTimeout(() => {
      this.#reconnectTimer = null;
      if (this.#active && !this.#ws) this.#open();
    }, delay);
  }

  #clearReconnect() {
    if (this.#reconnectTimer) clearTimeout(this.#reconnectTimer);
    this.#reconnectTimer = null;
  }

  // ---------------------------------------------------------------- receiving

  /** @param {string | ArrayBuffer} data */
  #onData(data) {
    let msg;
    try {
      msg = decode(typeof data === 'string' ? data : new Uint8Array(data));
    } catch {
      this.#transportLost('parse error', false);
      return;
    }
    this.#lastRecvAt = Date.now();
    const type = msg[0];
    if (!this.#welcomed) {
      if (type === T.WELCOME) this.#onWelcome(/** @type {any} */ (msg[1]));
      else if (type === T.ERROR) this.#onError(/** @type {any} */ (msg[1]));
      else this.#transportLost('parse error', false);
      return;
    }
    switch (type) {
      case T.EVENT:
      case T.REQUEST:
      case T.REPLY:
      case T.FAIL: {
        const seq = /** @type {number} */ (msg[1]);
        if (seq <= this.#inSeq) {
          this.#scheduleAck();
          return;
        }
        if (seq !== this.#inSeq + 1) {
          this.#transportLost('sequence gap', true);
          return;
        }
        this.#inSeq = seq;
        this.#scheduleAck();
        this.#dispatch(msg);
        return;
      }
      case T.VOLATILE:
        this.#onEvent(/** @type {string} */ (msg[1]), msg.slice(2));
        return;
      case T.ACK:
      case T.PONG:
        this.#onAck(/** @type {number} */ (msg[1]));
        return;
      case T.PING:
        this.#onAck(/** @type {number} */ (msg[1]));
        if (this.#ws) {
          this.#rawSend([T.PONG, this.#inSeq]);
          this.#unacked = 0;
        }
        return;
      case T.CLOSE:
        this.#onClose(/** @type {number} */ (msg[1]), /** @type {string} */ (msg[2]));
        return;
      default:
        this.#transportLost('parse error', false);
    }
  }

  /**
   * @param {{ sid: string, token: string, resumed: boolean, reason?: string, ack: number,
   *   pingInterval: number, pingTimeout: number, sessionTimeout: number, maxPayload: number }} w
   */
  #onWelcome(w) {
    if (typeof w.sid !== 'string' || typeof w.token !== 'string' || !Number.isInteger(w.ack)) {
      this.#transportLost('parse error', false);
      return;
    }
    const restored = this.#established && w.sid === this.#sid && w.resumed === true;
    if (!restored && (this.#established || w.sid !== this.#sid)) this.#resetSession();
    if (w.ack > this.#outSeq) {
      this.#transportLost('parse error', false);
      return;
    }
    this.#sid = w.sid;
    this.#token = w.token;
    this.#create = false;
    if (w.pingInterval > 0) this.#pingInterval = w.pingInterval;
    if (w.pingTimeout > 0) this.#pingTimeout = w.pingTimeout;
    if (w.maxPayload > 0) this.#maxPayload = w.maxPayload;
    if (this.#connectTimer) clearTimeout(this.#connectTimer);
    this.#connectTimer = null;

    this.#onAck(w.ack);
    // Re-sequencing is only safe while nothing of the session reached the server.
    if (!restored) this.#dropOversized();
    this.#welcomed = true;
    for (let i = this.#outHead; i < this.#out.length; i++) {
      const e = this.#out[i];
      this.#ws?.send(e.data);
      e.sent = true;
    }

    this.recovered = restored;
    this.#established = true;
    this.#attempts = 0;
    this.id = w.sid;
    this.connected = true;
    this.#lastRecvAt = Date.now();
    const period = Math.max(10, Math.min(1000, (this.#pingInterval + this.#pingTimeout) >> 2));
    this.#liveTimer = setInterval(() => {
      if (Date.now() - this.#lastRecvAt > this.#pingInterval + this.#pingTimeout) {
        this.#transportLost('ping timeout', true);
      }
    }, period);
    this.#lifecycle('connect');
  }

  /** @param {{ message?: string, data?: unknown }} e */
  #onError(e) {
    const err = new Error(typeof e.message === 'string' ? e.message : 'connection refused');
    if (e.data !== undefined) /** @type {any} */ (err).data = e.data;
    this.#active = false;
    this.#listen(false);
    this.#clearReconnect();
    this.#dropTransport(WsCode.NORMAL);
    this.#lifecycle('connect_error', err);
  }

  /**
   * CLOSE from the server: the session is over.
   * @param {number} code
   * @param {string} reason
   */
  #onClose(code, reason) {
    const wasConnected = this.connected;
    this.connected = false;
    this.#dropTransport(WsCode.NORMAL);
    if (code === CloseCode.NORMAL) {
      this.#active = false;
      this.#listen(false);
      this.#endSession();
      if (wasConnected) this.#lifecycle('disconnect', 'io server disconnect');
      return;
    }
    // Session terminated by the server for another reason: start a new one later.
    this.#resetSession();
    this.#sid = this.#token = null;
    this.#established = false;
    if (wasConnected) this.#lifecycle('disconnect', reason || 'io server disconnect');
    this.#scheduleReconnect(false);
  }

  /** @param {unknown[]} msg */
  #dispatch(msg) {
    switch (msg[0]) {
      case T.EVENT:
        this.#onEvent(/** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REQUEST:
        this.#onRequest(/** @type {number} */ (msg[1]), /** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REPLY:
        this.#answer(/** @type {number} */ (msg[2]), null, msg.slice(3));
        return;
      case T.FAIL: {
        const f = /** @type {{ code: string, message?: string, data?: unknown }} */ (msg[3]);
        this.#answer(/** @type {number} */ (msg[2]),
          new RemoteError(typeof f.message === 'string' ? f.message : f.code, f.data, f.code));
      }
    }
  }

  #onEvent(name, args) {
    if (RESERVED_EVENTS.has(name)) return;
    try {
      for (const fn of this.#any) fn.call(this, name, ...args);
      emitLocal.call(this, name, ...args);
    } catch (err) {
      this.#report(err);
    }
  }

  #onRequest(seq, name, args) {
    const handler = RESERVED_EVENTS.has(name) ? undefined : this.#handlers.get(name);
    if (handler) {
      let result;
      try {
        result = handler.apply(this, args);
      } catch (err) {
        this.#failRequest(seq, err);
        return;
      }
      if (result && typeof result.then === 'function') {
        result.then((v) => this.#reply(seq, v === undefined ? [] : [v]), (err) => this.#failRequest(seq, err));
      } else {
        this.#reply(seq, result === undefined ? [] : [result]);
      }
      return;
    }
    if (RESERVED_EVENTS.has(name) || (!this.hasListeners(name) && this.#any.length === 0)) {
      this.#sendAnswer(T.FAIL, [seq, { code: FailCode.NO_HANDLER, message: `no handler for "${name}"` }]);
      return;
    }
    let answered = false;
    const ack = (...reply) => {
      if (answered) return;
      answered = true;
      this.#reply(seq, reply);
    };
    try {
      for (const fn of this.#any) fn.call(this, name, ...args, ack);
      emitLocal.call(this, name, ...args, ack);
    } catch (err) {
      this.#report(err);
    }
  }

  #reply(seq, args) {
    try {
      this.#sendAnswer(T.REPLY, [seq, ...args]);
    } catch (err) {
      this.#report(err);
      this.#sendAnswer(T.FAIL, [seq, { code: FailCode.INTERNAL, message: 'reply could not be sent' }]);
    }
  }

  #failRequest(seq, err) {
    if (err instanceof RemoteError) {
      const failure = { code: FailCode.APP, message: err.message };
      if (err.data !== undefined) failure.data = err.data;
      this.#sendAnswer(T.FAIL, [seq, failure]);
      return;
    }
    this.#report(err);
    this.#sendAnswer(T.FAIL, [seq, { code: FailCode.INTERNAL, message: 'internal error' }]);
  }

  #sendAnswer(type, values) {
    if (!this.#active && !this.#ws) return;
    this.#sendReliable(type, prepareTail(values));
  }

  #answer(reqSeq, err, args) {
    const p = this.#pending.get(reqSeq);
    if (!p) return;
    this.#pending.delete(reqSeq);
    if (p.timer) clearTimeout(p.timer);
    try {
      p.cb(err, args);
    } catch (e) {
      this.#report(e);
    }
  }

  #report(err) {
    // Errors thrown by application handlers must not break the protocol state.
    queueMicrotask(() => {
      throw err;
    });
  }

  // ---------------------------------------------------------------- acks and buffer

  #scheduleAck() {
    if (++this.#unacked >= this.#opts.ackThreshold) {
      this.#flushAck();
    } else if (!this.#ackTimer) {
      this.#ackTimer = setTimeout(() => {
        this.#ackTimer = null;
        this.#flushAck();
      }, this.#opts.ackDelay);
    }
  }

  #flushAck() {
    if (this.#ackTimer) clearTimeout(this.#ackTimer);
    this.#ackTimer = null;
    if (this.#unacked === 0 || !this.#ws || !this.#welcomed) return;
    this.#unacked = 0;
    this.#rawSend([T.ACK, this.#inSeq]);
  }

  /** @param {number} n */
  #onAck(n) {
    if (n > this.#outSeq) {
      this.#transportLost('parse error', false);
      return;
    }
    const out = this.#out;
    let head = this.#outHead;
    while (head < out.length && out[head].seq <= n) {
      this.#outBytes -= out[head].size;
      head++;
    }
    if (head === out.length) {
      this.#out = [];
      head = 0;
    } else if (head > 1024 && head > out.length >>> 1) {
      this.#out = out.slice(head);
      head = 0;
    }
    this.#outHead = head;
  }

  /** Buffered messages larger than the server's limit can never be delivered. */
  #dropOversized() {
    const max = this.#maxPayload;
    if (max === Infinity) return;
    const live = this.#out.slice(this.#outHead);
    if (!live.some((e) => e.size > max)) return;
    const keep = live.filter((e) => e.size <= max);
    for (const e of live) {
      if (e.size <= max) continue;
      const p = this.#pending.get(e.seq);
      if (p) this.#answer(e.seq, new RangeError(`message exceeds maxPayload (${max} bytes)`));
    }
    this.#renumber(keep);
  }

  /**
   * After a session loss (PROTOCOL.md §8.3): keep messages never transmitted (re-sequenced),
   * drop transmitted-but-unacknowledged ones unless `resendUnacked`, fail their requests.
   */
  #resetSession() {
    const keep = [];
    const dropped = [];
    for (let i = this.#outHead; i < this.#out.length; i++) {
      const e = this.#out[i];
      if (e.type !== T.EVENT && e.type !== T.REQUEST) continue;
      if (!e.sent || this.#opts.resendUnacked) keep.push(e);
      // dropped requests are reported by rejecting them with SessionLostError
      else if (e.type === T.EVENT) dropped.push(e);
    }
    const kept = new Set(keep.map((e) => e.seq));
    for (const [seq, p] of [...this.#pending]) {
      if (kept.has(seq)) continue;
      this.#pending.delete(seq);
      if (p.timer) clearTimeout(p.timer);
      try {
        p.cb(new SessionLostError());
      } catch (err) {
        this.#report(err);
      }
    }
    this.#inSeq = 0;
    this.#unacked = 0;
    this.#renumber(keep);
    this.#established = false;
    if (dropped.length && this.#opts.onDrop) {
      try {
        this.#opts.onDrop(dropped.map((e) => ({ event: /** @type {string} */ (e.event), args: e.args ?? [] })));
      } catch (err) {
        this.#report(err);
      }
    }
  }

  /**
   * Replaces the outbound buffer with `entries`, numbered from 1, moving their pending requests.
   * @param {OutEntry[]} entries
   */
  #renumber(entries) {
    const pending = new Map();
    let seq = 0;
    let bytes = 0;
    for (const e of entries) {
      const p = this.#pending.get(e.seq);
      e.seq = ++seq;
      e.data = encodeWithTail(e.type, e.seq, e.tail);
      e.size = byteLength(e.data);
      e.sent = false;
      bytes += e.size;
      if (p) {
        p.seq = e.seq;
        pending.set(e.seq, p);
      }
    }
    // pending requests not in `entries` were failed by the caller
    this.#pending = pending;
    this.#out = entries;
    this.#outHead = 0;
    this.#outBytes = bytes;
    this.#outSeq = seq;
  }

  /** Forgets the session completely (explicit disconnect). */
  #endSession() {
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const p of pending) {
      if (p.timer) clearTimeout(p.timer);
      try {
        p.cb(new SessionLostError());
      } catch (err) {
        this.#report(err);
      }
    }
    this.#out = [];
    this.#outHead = 0;
    this.#outBytes = 0;
    this.#outSeq = 0;
    this.#inSeq = 0;
    this.#unacked = 0;
    this.#sid = this.#token = null;
    this.#established = false;
    this.connected = false;
    this.recovered = false;
  }

  /**
   * Queues a reliable message and sends it if possible.
   * @param {number} type
   * @param {import('../shared/codec.js').Tail} tail
   * @param {string} [event]
   * @param {unknown[]} [args]
   * @returns {number} seq
   */
  #sendReliable(type, tail, event, args) {
    const seq = this.#outSeq + 1;
    const data = encodeWithTail(type, seq, tail);
    const size = byteLength(data);
    if (size > this.#maxPayload) throw new RangeError(`message exceeds maxPayload (${this.#maxPayload} bytes)`);
    const o = this.#opts;
    if (this.#out.length - this.#outHead >= o.maxBufferedMessages || this.#outBytes + size > o.maxBufferedBytes) {
      throw new RangeError('dxsocket send buffer is full');
    }
    this.#outSeq = seq;
    /** @type {OutEntry} */
    const entry = { seq, type, tail, data, size, sent: false, event, args };
    this.#out.push(entry);
    this.#outBytes += size;
    if (this.#ws && this.#welcomed) {
      this.#ws.send(data);
      entry.sent = true;
    }
    return seq;
  }

  /** @param {unknown[]} msg control message */
  #rawSend(msg) {
    try {
      this.#ws?.send(JSON.stringify(msg));
    } catch {
      // the transport is closing; the close handler takes over
    }
  }

  // ---------------------------------------------------------------- page lifecycle

  #onVisibility = () => {
    if (globalThis.document?.visibilityState === 'visible') this.probe();
  };

  #onPageShow = (/** @type {PageTransitionEvent} */ e) => {
    if (!e.persisted) return;
    this.#frozen = false;
    this.probe();
  };

  #onPageHide = (/** @type {PageTransitionEvent} */ e) => {
    if (e.persisted) {
      // Into bfcache: keep the session, drop the transport, resume on pageshow.
      this.#frozen = true;
      this.#clearReconnect();
      const wasConnected = this.connected;
      this.#dropTransport(WsCode.NORMAL);
      this.connected = false;
      if (wasConnected) this.#lifecycle('disconnect', 'transport close');
      return;
    }
    // Leaving for good: free the session on the server right away.
    if (this.#ws && this.#welcomed) this.#rawSend([T.CLOSE, CloseCode.NORMAL, '']);
  };

  #onProbeEvent = () => this.probe();

  /** @param {boolean} on */
  #listen(on) {
    if (!this.#opts.lifecycle || on === this.#listening) return;
    const win = typeof window !== 'undefined' ? window : null;
    const doc = typeof document !== 'undefined' ? document : null;
    if (!win || !doc) return;
    this.#listening = on;
    const m = on ? 'addEventListener' : 'removeEventListener';
    doc[m]('visibilitychange', this.#onVisibility);
    doc[m]('resume', this.#onProbeEvent);
    win[m]('online', this.#onProbeEvent);
    win[m]('pageshow', this.#onPageShow);
    win[m]('pagehide', this.#onPageHide);
    /** @type {any} */ (globalThis.navigator)?.connection?.[m]?.('change', this.#onProbeEvent);
  }

  // ---------------------------------------------------------------- public API

  #lifecycle(event, ...args) {
    try {
      emitLocal.call(this, event, ...args);
    } catch (err) {
      this.#report(err);
    }
  }

  /**
   * Sends an event. With a trailing function argument it becomes a request: the function gets
   * the reply arguments (with `timeout()`: `(err, ...args)`; without it, it is not called if the
   * request fails). Emits while disconnected are buffered and delivered after (re)connecting.
   * @param {string} event
   * @param {...unknown} args
   * @returns {this}
   */
  emit(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#flagTimeout;
    const volatile = this.#flagVolatile;
    this.#flagTimeout = 0;
    this.#flagVolatile = false;
    if (typeof args[args.length - 1] === 'function') {
      const fn = /** @type {Function} */ (args.pop());
      this.#request(event, args, timeout, timeout > 0
        ? (err, reply = []) => fn(err, ...reply)
        : (err, reply = []) => { if (!err) fn(...reply); });
      return this;
    }
    if (volatile) {
      const ws = this.#ws;
      if (ws && this.#welcomed && ws.bufferedAmount < 1024 * 1024) {
        const data = encodeWithTail(T.VOLATILE, null, prepareTail([event, ...args]));
        if (byteLength(data) <= this.#maxPayload) ws.send(data);
      }
      return this;
    }
    this.#sendReliable(T.EVENT, prepareTail([event, ...args]), event, args);
    return this;
  }

  /** socket.io alias: `emit("message", ...args)`. */
  send(...args) {
    return this.emit('message', ...args);
  }

  /**
   * Sends a request; resolves with the first reply argument. Rejects with RemoteError,
   * TimeoutError (see `timeout()`), SessionLostError or RangeError (too large / buffer full).
   * @param {string} event
   * @param {...unknown} args
   * @returns {Promise<any>}
   */
  request(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#flagTimeout;
    this.#flagTimeout = 0;
    this.#flagVolatile = false;
    return new Promise((resolve, reject) => {
      try {
        this.#request(event, args, timeout, (err, reply = []) => (err ? reject(err) : resolve(reply[0])));
      } catch (err) {
        reject(err);
      }
    });
  }

  /** socket.io-compatible alias of `request`. */
  emitWithAck(event, ...args) {
    return this.request(event, ...args);
  }

  #request(event, args, timeout, cb) {
    const tail = prepareTail([event, ...args]);
    /** @type {Pending} */
    const p = { seq: this.#outSeq + 1, cb, timer: null };
    this.#pending.set(p.seq, p);
    try {
      this.#sendReliable(T.REQUEST, tail, event, args);
    } catch (err) {
      this.#pending.delete(p.seq);
      throw err;
    }
    if (timeout > 0) {
      p.timer = setTimeout(() => {
        if (this.#pending.get(p.seq) !== p) return;
        this.#pending.delete(p.seq);
        cb(new TimeoutError());
      }, timeout);
    }
  }

  /**
   * Sets a timeout for the next request (`emit` with a callback, `request`).
   * @param {number} ms
   * @returns {this}
   */
  timeout(ms) {
    this.#flagTimeout = ms;
    return this;
  }

  /** The next emit is dropped unless it can be sent right now. */
  get volatile() {
    this.#flagVolatile = true;
    return this;
  }

  compress() {
    return this;
  }

  /**
   * Registers a handler for requests from the server: its return value (or resolved value) is
   * the reply; a thrown RemoteError is sent as `FAIL APP`, other errors as `FAIL INTERNAL`.
   * @param {string} name
   * @param {(...args: any[]) => unknown} fn
   * @returns {this}
   */
  handle(name, fn) {
    this.#handlers.set(name, fn);
    return this;
  }

  /** @returns {this} */
  unhandle(name) {
    this.#handlers.delete(name);
    return this;
  }

  onAny(fn) {
    this.#any = [...this.#any, fn];
    return this;
  }

  prependAny(fn) {
    this.#any = [fn, ...this.#any];
    return this;
  }

  offAny(fn) {
    this.#any = fn ? this.#any.filter((f) => f !== fn) : [];
    return this;
  }

  listenersAny() {
    return [...this.#any];
  }

  /** Number of messages waiting for acknowledgement (or for a connection). */
  get bufferedCount() {
    return this.#out.length - this.#outHead;
  }
}
