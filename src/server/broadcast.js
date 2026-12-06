// Room-based targeting: io.to(...).except(...).emit(...).
// Chained to() is a union of rooms, except() excludes every socket in the given rooms.

import { RESERVED_EVENTS, T } from '../shared/constants.js';
import { prepare } from './packet.js';

/** @param {string | string[] | Iterable<string>} rooms */
function toList(rooms) {
  if (typeof rooms === 'string' || typeof rooms === 'number') return [String(rooms)];
  return Array.from(rooms, String);
}

export class BroadcastOperator {
  /** @type {import('./namespace.js').Namespace} */
  #nsp;
  /** @type {Set<string>} */
  #rooms;
  /** @type {Set<string>} */
  #except;
  #volatile;

  /**
   * @param {import('./namespace.js').Namespace} nsp
   * @param {Set<string>} [rooms]
   * @param {Set<string>} [except]
   * @param {boolean} [volatile]
   */
  constructor(nsp, rooms = new Set(), except = new Set(), volatile = false) {
    this.#nsp = nsp;
    this.#rooms = rooms;
    this.#except = except;
    this.#volatile = volatile;
  }

  /**
   * Targets sockets in the given room(s), in addition to the rooms already targeted.
   * @param {string | string[]} rooms
   */
  to(rooms) {
    const next = new Set(this.#rooms);
    for (const r of toList(rooms)) next.add(r);
    return new BroadcastOperator(this.#nsp, next, this.#except, this.#volatile);
  }

  in(rooms) {
    return this.to(rooms);
  }

  /**
   * Excludes sockets in the given room(s).
   * @param {string | string[]} rooms
   */
  except(rooms) {
    const next = new Set(this.#except);
    for (const r of toList(rooms)) next.add(r);
    return new BroadcastOperator(this.#nsp, this.#rooms, next, this.#volatile);
  }

  get volatile() {
    return new BroadcastOperator(this.#nsp, this.#rooms, this.#except, true);
  }

  /** Accepted for socket.io compatibility (single-process server). */
  get local() {
    return this;
  }

  compress() {
    return this;
  }

  /**
   * @param {string} event
   * @param {...unknown} args
   * @returns {boolean}
   */
  emit(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    if (typeof args[args.length - 1] === 'function') {
      throw new Error('acknowledgements are not supported when broadcasting');
    }
    const prepared = prepare([event, ...args], this.#nsp.server.opts.maxPayload);
    for (const socket of this.#targets()) {
      const session = socket._session;
      if (this.#volatile) session.sendVolatile(prepared);
      else session.sendReliable(T.EVENT, prepared);
    }
    return true;
  }

  /** @returns {Promise<import('./socket.js').Socket[]>} */
  async fetchSockets() {
    return [...this.#targets()];
  }

  /** @param {string | string[]} rooms */
  socketsJoin(rooms) {
    for (const s of [...this.#targets()]) s.join(rooms);
  }

  /** @param {string | string[]} rooms */
  socketsLeave(rooms) {
    const list = toList(rooms);
    for (const s of [...this.#targets()]) for (const r of list) s.leave(r);
  }

  disconnectSockets() {
    for (const s of [...this.#targets()]) s.disconnect();
  }

  /** @returns {Iterable<import('./socket.js').Socket>} */
  #targets() {
    const nsp = this.#nsp;
    /** @type {Set<import('./socket.js').Socket> | null} */
    let excluded = null;
    if (this.#except.size) {
      excluded = new Set();
      for (const r of this.#except) {
        const members = nsp._rooms.get(r);
        if (members) for (const s of members) excluded.add(s);
      }
    }
    /** @type {Iterable<import('./socket.js').Socket>} */
    let base;
    if (this.#rooms.size === 0) {
      base = nsp.sockets.values();
    } else if (this.#rooms.size === 1) {
      base = nsp._rooms.get(this.#rooms.values().next().value) ?? [];
    } else {
      const union = new Set();
      for (const r of this.#rooms) {
        const members = nsp._rooms.get(r);
        if (members) for (const s of members) union.add(s);
      }
      base = union;
    }
    if (!excluded) return base;
    const result = [];
    for (const s of base) if (!excluded.has(s)) result.push(s);
    return result;
  }
}
