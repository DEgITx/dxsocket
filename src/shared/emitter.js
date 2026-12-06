/**
 * Minimal event emitter usable in Node and browsers.
 * Listener arrays are copy-on-write, so adding/removing listeners during `emit` is safe.
 */
export class Emitter {
  /** @type {Map<string, Function[]>} */
  #listeners = new Map();

  /**
   * @param {string} event
   * @param {Function} fn
   * @returns {this}
   */
  on(event, fn) {
    const list = this.#listeners.get(event);
    this.#listeners.set(event, list ? [...list, fn] : [fn]);
    return this;
  }

  /** @returns {this} */
  addListener(event, fn) {
    return this.on(event, fn);
  }

  /**
   * @param {string} event
   * @param {Function} fn
   * @returns {this}
   */
  once(event, fn) {
    const wrapper = (...args) => {
      this.off(event, wrapper);
      fn.apply(this, args);
    };
    wrapper.fn = fn;
    return this.on(event, wrapper);
  }

  /**
   * Removes a listener, all listeners of an event, or all listeners.
   * @param {string} [event]
   * @param {Function} [fn]
   * @returns {this}
   */
  off(event, fn) {
    if (event === undefined) {
      this.#listeners.clear();
      return this;
    }
    const list = this.#listeners.get(event);
    if (!list) return this;
    if (fn === undefined) {
      this.#listeners.delete(event);
      return this;
    }
    const idx = list.findIndex((l) => l === fn || l.fn === fn);
    if (idx === -1) return this;
    if (list.length === 1) {
      this.#listeners.delete(event);
    } else {
      this.#listeners.set(event, list.filter((_, i) => i !== idx));
    }
    return this;
  }

  /** @returns {this} */
  removeListener(event, fn) {
    return this.off(event, fn);
  }

  /** @returns {this} */
  removeAllListeners(event) {
    return this.off(event);
  }

  /**
   * Calls the listeners synchronously. Exceptions propagate to the caller.
   * @param {string} event
   * @param {...unknown} args
   * @returns {boolean} whether there were listeners
   */
  emit(event, ...args) {
    const list = this.#listeners.get(event);
    if (!list) return false;
    for (let i = 0; i < list.length; i++) list[i].apply(this, args);
    return true;
  }

  /**
   * @param {string} event
   * @returns {Function[]}
   */
  listeners(event) {
    const list = this.#listeners.get(event);
    return list ? list.map((l) => l.fn ?? l) : [];
  }

  /**
   * @param {string} event
   * @returns {boolean}
   */
  hasListeners(event) {
    return this.#listeners.has(event);
  }

  /** @returns {number} */
  listenerCount(event) {
    return this.#listeners.get(event)?.length ?? 0;
  }
}
