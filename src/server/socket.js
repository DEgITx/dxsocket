// Server-side Socket: the application's view of one session.

import { Emitter } from '../shared/emitter.js';
import { CloseCode, FailCode, RESERVED_EVENTS } from '../shared/constants.js';
import { RemoteError } from '../shared/errors.js';
import { BroadcastOperator } from './broadcast.js';
import { prepare } from './packet.js';

const emitLocal = Emitter.prototype.emit;

/**
 * @typedef {object} Handshake
 * @property {Record<string, string | string[] | undefined>} headers
 * @property {string} address remote address of the connection that created the session
 * @property {Record<string, string>} query
 * @property {unknown} auth `HELLO.auth`
 * @property {string} time
 * @property {number} issued
 * @property {string} url
 * @property {boolean} secure
 */

/**
 * @typedef {object} ConnInfo the transport currently attached (or last attached)
 * @property {'websocket' | 'http'} transport
 * @property {string} address
 * @property {Record<string, string | string[] | undefined>} headers
 */

export class Socket extends Emitter {
  /** Session id; stable across reconnects. */
  id;
  /** @type {import('./namespace.js').Namespace} */
  nsp;
  /** @type {Handshake} */
  handshake;
  /** @type {ConnInfo} */
  conn;
  /** Arbitrary application data that lives as long as the session. */
  data = {};
  /** @type {Set<string>} */
  rooms = new Set();
  /** Always false: a recovered session does not fire "connection" again. Kept for socket.io compatibility. */
  recovered = false;

  /** @type {import('./session.js').Session} */
  #session;
  /** @type {Function[]} */
  #any = [];
  /** @type {Map<string, Function>} */
  #handlers = new Map();
  #timeout = 0;
  #volatile = false;

  /**
   * @param {import('./namespace.js').Namespace} nsp
   * @param {import('./session.js').Session} session
   * @param {Handshake} handshake
   * @param {ConnInfo} conn
   */
  constructor(nsp, session, handshake, conn) {
    super();
    this.nsp = nsp;
    this.id = session.sid;
    this.#session = session;
    this.handshake = handshake;
    this.conn = conn;
  }

  /** The server this socket belongs to. */
  get server() {
    return this.nsp.server;
  }

  /** Whether the client is reachable right now (WebSocket attached or HTTP used recently). */
  get connected() {
    return this.#session.state === 'active';
  }

  /** Whether the session has ended. */
  get disconnected() {
    return this.#session.closed;
  }

  /** @returns {'websocket' | 'http' | null} */
  get transport() {
    return this.#session.transport;
  }

  // ---------------------------------------------------------------- emitting

  /**
   * Sends an event to the client. With a trailing function argument the event becomes a
   * request and the function receives the reply arguments (with `timeout()`: `(err, ...args)`).
   * @param {string} event
   * @param {...unknown} args
   * @returns {boolean}
   */
  emit(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#timeout;
    const volatile = this.#volatile;
    this.#timeout = 0;
    this.#volatile = false;
    const session = this.#session;
    if (typeof args[args.length - 1] === 'function') {
      const fn = /** @type {Function} */ (args.pop());
      session.request(event, args, timeout, timeout > 0
        ? (err, reply = []) => fn(err, ...reply)
        : (err, reply = []) => { if (!err) fn(...reply); });
      return true;
    }
    if (volatile) {
      if (!session.ws) return false;
      return session.sendVolatile(prepare([event, ...args], this.server.opts.maxPayload));
    }
    return session.event(event, args) > 0;
  }

  /**
   * Sends a request and resolves with the first reply argument.
   * Rejects with RemoteError, TimeoutError (see `timeout()`) or SessionLostError.
   * @param {string} event
   * @param {...unknown} args
   * @returns {Promise<any>}
   */
  request(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#timeout;
    this.#timeout = 0;
    this.#volatile = false;
    return new Promise((resolve, reject) => {
      this.#session.request(event, args, timeout, (err, reply = []) => {
        if (err) reject(err);
        else resolve(reply[0]);
      });
    });
  }

  /** socket.io-compatible alias of `request`. */
  emitWithAck(event, ...args) {
    return this.request(event, ...args);
  }

  /**
   * Sets a timeout for the next request (`emit` with a callback or `request`).
   * @param {number} ms
   * @returns {this}
   */
  timeout(ms) {
    this.#timeout = ms;
    return this;
  }

  /** The next emit is volatile: dropped if the client is not reachable right now. */
  get volatile() {
    this.#volatile = true;
    return this;
  }

  /** Accepted for socket.io compatibility; compression is negotiated by the transport. */
  compress() {
    return this;
  }

  // ---------------------------------------------------------------- handlers

  /**
   * Registers a request handler for this socket. Its return value (or resolved value) is the
   * reply; a thrown RemoteError is sent as `FAIL APP`, any other error as `FAIL INTERNAL`.
   * Takes precedence over namespace handlers and `on()` listeners.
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

  /** Adds a listener called for every incoming event: `(event, ...args)`. */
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

  // ---------------------------------------------------------------- rooms

  /**
   * @param {string | string[]} rooms
   * @returns {this}
   */
  join(rooms) {
    for (const r of Array.isArray(rooms) ? rooms : [rooms]) this.nsp._join(this, String(r));
    return this;
  }

  /**
   * @param {string} room
   * @returns {this}
   */
  leave(room) {
    this.nsp._leave(this, String(room));
    return this;
  }

  /** Broadcast to rooms, excluding this socket. */
  to(rooms) {
    return new BroadcastOperator(this.nsp, undefined, new Set([this.id])).to(rooms);
  }

  in(rooms) {
    return this.to(rooms);
  }

  except(rooms) {
    return new BroadcastOperator(this.nsp, undefined, new Set([this.id])).except(rooms);
  }

  /** Broadcast to every socket of the namespace except this one. */
  get broadcast() {
    return new BroadcastOperator(this.nsp, undefined, new Set([this.id]));
  }

  // ---------------------------------------------------------------- lifecycle

  /**
   * Ends the session (the client is told not to reconnect).
   * @returns {this}
   */
  disconnect() {
    this.#session.terminate(CloseCode.NORMAL, 'server namespace disconnect');
    return this;
  }

  // ---------------------------------------------------------------- internal

  /** @internal */
  get _session() {
    return this.#session;
  }

  /** @internal */
  _lifecycle(event, ...args) {
    try {
      emitLocal.call(this, event, ...args);
    } catch (err) {
      this.server._reportError(err, this, event);
    }
  }

  /** @internal */
  _onClose(reason) {
    this._lifecycle('disconnecting', reason);
    this.nsp._remove(this);
    this._lifecycle('disconnect', reason);
  }

  /**
   * @internal
   * @param {string} name
   * @param {unknown[]} args
   */
  _onEvent(name, args) {
    if (RESERVED_EVENTS.has(name)) return;
    try {
      for (const fn of this.#any) fn.call(this, name, ...args);
      emitLocal.call(this, name, ...args);
    } catch (err) {
      this.server._reportError(err, this, name);
    }
  }

  /**
   * @internal
   * @param {number} seq
   * @param {string} name
   * @param {unknown[]} args
   */
  _onRequest(seq, name, args) {
    const session = this.#session;
    const own = this.#handlers.get(name);
    const shared = own ? undefined : this.nsp._handlers.get(name);
    if ((own || shared) && !RESERVED_EVENTS.has(name)) {
      let result;
      try {
        result = own ? own.apply(this, args) : shared.call(this.nsp, this, ...args);
      } catch (err) {
        this.#failWith(seq, name, err);
        return;
      }
      if (result && typeof result.then === 'function') {
        result.then(
          (v) => session.reply(seq, v === undefined ? [] : [v]),
          (err) => this.#failWith(seq, name, err),
        );
      } else {
        session.reply(seq, result === undefined ? [] : [result]);
      }
      return;
    }

    // onAny() listeners observe; they do not answer requests, so without a listener for this
    // name the requester gets NO_HANDLER instead of waiting for its timeout
    if (RESERVED_EVENTS.has(name) || !this.hasListeners(name)) {
      session.fail(seq, { code: FailCode.NO_HANDLER, message: `no handler for "${name}"` });
      return;
    }
    let answered = false;
    const ack = (...reply) => {
      if (answered) return;
      answered = true;
      session.reply(seq, reply);
    };
    try {
      for (const fn of this.#any) fn.call(this, name, ...args, ack);
      emitLocal.call(this, name, ...args, ack);
    } catch (err) {
      this.server._reportError(err, this, name);
    }
  }

  #failWith(seq, name, err) {
    if (err instanceof RemoteError) {
      const failure = { code: FailCode.APP, message: err.message };
      if (err.data !== undefined) failure.data = err.data;
      this.#session.fail(seq, failure);
      return;
    }
    this.server._reportError(err, this, name);
    this.#session.fail(seq, { code: FailCode.INTERNAL, message: 'internal error' });
  }
}
