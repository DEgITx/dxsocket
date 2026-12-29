// A namespace: its sockets, rooms, middlewares and shared request handlers.

import { Emitter } from '../shared/emitter.js';
import { BroadcastOperator } from './broadcast.js';
import { UploadStore } from './upload.js';

const emitLocal = Emitter.prototype.emit;

/**
 * @typedef {(socket: import('./socket.js').Socket, next: (err?: Error) => void) => void} Middleware
 */

export class Namespace extends Emitter {
  /** @type {string} */
  name;
  /** @type {import('./server.js').Server} */
  server;
  /** @type {Map<string, import('./socket.js').Socket>} */
  sockets = new Map();

  /** @internal @type {Map<string, Set<import('./socket.js').Socket>>} */
  _rooms = new Map();
  /** @internal @type {Map<string, Function>} */
  _handlers = new Map();
  /** @internal @type {Map<string, UploadStore>} */
  _uploads = new Map();
  /** @type {Middleware[]} */
  #middlewares = [];

  /**
   * @param {import('./server.js').Server} server
   * @param {string} name
   */
  constructor(server, name) {
    super();
    this.server = server;
    this.name = name;
  }

  /** Room name → set of socket ids, for introspection. */
  get rooms() {
    const out = new Map();
    for (const [room, members] of this._rooms) out.set(room, new Set([...members].map((s) => s.id)));
    return out;
  }

  /**
   * Adds a connection middleware. It runs once per session, before "connection".
   * Calling `next(err)` refuses the client: it receives `connect_error` with `err.message` and
   * `err.data`, and tries again by itself only if there is `err.retryAfter` (ms). A middleware that
   * takes longer than `middlewareTimeout` is a temporary refusal.
   * @param {Middleware} fn
   * @returns {this}
   */
  use(fn) {
    this.#middlewares.push(fn);
    return this;
  }

  /**
   * Registers a request handler shared by all sockets of the namespace:
   * `(socket, ...args) => result | Promise<result>`. A thrown RemoteError is sent as
   * `FAIL APP`, any other error as `FAIL INTERNAL`. Also called, without a reply, for events that
   * have no `on()` listener.
   * @param {string} name
   * @param {(socket: import('./socket.js').Socket, ...args: any[]) => unknown} fn
   * @returns {this}
   */
  handle(name, fn) {
    this._handlers.set(name, fn);
    return this;
  }

  /** @returns {this} */
  unhandle(name) {
    this._handlers.delete(name);
    return this;
  }

  /**
   * Receives files sent with `socket.upload(name, file)`. They are written to `opts.dir` as they arrive, so
   * their size does not matter for the memory, and interrupted ones go on, also after a restart. The handler
   * gets the path of the complete file: it moves or reads the file, which is deleted afterwards. Its result (JSON)
   * is what `upload()` resolves with; a thrown RemoteError rejects it.
   * @param {string} name
   * @param {import('./upload.js').UploadOptions} opts
   * @param {import('./upload.js').UploadHandler} fn
   * @returns {this}
   */
  handleUpload(name, opts, fn) {
    this._uploads.set(name, new UploadStore(this.server, `${this.name} ${name}`, opts, fn));
    return this;
  }

  // ---------------------------------------------------------------- broadcasting

  to(rooms) {
    return new BroadcastOperator(this).to(rooms);
  }

  in(rooms) {
    return this.to(rooms);
  }

  except(rooms) {
    return new BroadcastOperator(this).except(rooms);
  }

  get volatile() {
    return new BroadcastOperator(this).volatile;
  }

  get local() {
    return new BroadcastOperator(this);
  }

  compress() {
    return new BroadcastOperator(this);
  }

  /**
   * Sends an event to every socket of the namespace.
   * @param {string} event
   * @param {...unknown} args
   */
  emit(event, ...args) {
    return new BroadcastOperator(this).emit(event, ...args);
  }

  /** socket.io alias of `emit`. */
  send(...args) {
    return this.emit('message', ...args);
  }

  fetchSockets() {
    return new BroadcastOperator(this).fetchSockets();
  }

  socketsJoin(rooms) {
    new BroadcastOperator(this).socketsJoin(rooms);
  }

  socketsLeave(rooms) {
    new BroadcastOperator(this).socketsLeave(rooms);
  }

  disconnectSockets() {
    new BroadcastOperator(this).disconnectSockets();
  }

  // ---------------------------------------------------------------- internal

  /**
   * Runs the middlewares for a new session.
   * @internal
   * @param {import('./socket.js').Socket} socket
   * @returns {Promise<void>} rejects with the middleware error
   */
  _runMiddlewares(socket) {
    const list = this.#middlewares;
    if (list.length === 0) return Promise.resolve();
    const ms = this.server.opts.middlewareTimeout;
    return new Promise((resolve, reject) => {
      let done = false;
      /** @type {NodeJS.Timeout | undefined} */
      let timer;
      const finish = (err) => {
        done = true;
        clearTimeout(timer);
        if (err) reject(err);
        else resolve();
      };
      const run = (i) => {
        if (i === list.length) return finish();
        let called = false;
        const next = (err) => {
          if (called || done) return;
          called = true;
          if (err) finish(err);
          else run(i + 1);
        };
        // `throw undefined` and `Promise.reject()` are refusals too, unlike `next()`
        const refuse = (err) => next(err || new Error('connection refused'));
        try {
          const r = list[i](socket, next);
          if (r && typeof r.then === 'function') r.then(undefined, refuse);
        } catch (err) {
          refuse(err);
        }
      };
      if (ms > 0 && Number.isFinite(ms)) {
        timer = setTimeout(() => {
          finish(Object.assign(new Error('middleware timeout'), { retryAfter: 0 }));
          this.server._reportError(new Error(`a middleware has not called next() within ${ms} ms`), socket, 'middleware');
        }, Math.min(ms, 2 ** 31 - 1));
        timer.unref();
      }
      run(0);
    });
  }

  /**
   * @internal
   * @param {import('./socket.js').Socket} socket
   */
  _add(socket) {
    this.sockets.set(socket.id, socket);
    this._join(socket, socket.id);
  }

  /** @internal */
  _onConnection(socket) {
    try {
      emitLocal.call(this, 'connection', socket);
      emitLocal.call(this, 'connect', socket);
    } catch (err) {
      this.server._reportError(err, socket, 'connection');
    }
  }

  /** @internal */
  _remove(socket) {
    for (const room of socket.rooms) {
      const members = this._rooms.get(room);
      if (members) {
        members.delete(socket);
        if (members.size === 0) this._rooms.delete(room);
      }
    }
    socket.rooms.clear();
    this.sockets.delete(socket.id);
  }

  /** @internal */
  _join(socket, room) {
    if (socket.disconnected || socket.rooms.has(room)) return;
    socket.rooms.add(room);
    let members = this._rooms.get(room);
    if (!members) this._rooms.set(room, (members = new Set()));
    members.add(socket);
  }

  /** @internal */
  _leave(socket, room) {
    if (!socket.rooms.delete(room)) return;
    const members = this._rooms.get(room);
    if (!members) return;
    members.delete(socket);
    if (members.size === 0) this._rooms.delete(room);
  }
}
