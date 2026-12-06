// Server side of a session (PROTOCOL.md §5, §6): sequence numbers, the outbound buffer,
// acknowledgements, retransmission, heartbeats and expiry. Transport-agnostic except for the
// attached WebSocket.

import { CloseCode, FailCode, LostReason, T, WsCode } from '../shared/constants.js';
import { RemoteError, SessionLostError, TimeoutError } from '../shared/errors.js';
import { pack, packControl, prepare } from './packet.js';

/**
 * @typedef {import('./ws/connection.js').WebSocketConnection} WebSocketConnection
 * @typedef {import('./packet.js').Packet} Packet
 * @typedef {import('./packet.js').Prepared} Prepared
 */

/**
 * @typedef {object} Pending a request we sent to the client
 * @property {(err: Error | null, args?: unknown[]) => void} cb
 * @property {NodeJS.Timeout | null} timer
 */

export class Session {
  /** @type {import('./server.js').Server} */
  server;
  /** @type {import('./namespace.js').Namespace} */
  nsp;
  /** @type {string} */
  sid;
  /** @type {string} */
  token;
  /** @type {import('./socket.js').Socket} */
  socket;

  /** @type {WebSocketConnection | null} */
  ws = null;
  /** @type {'active' | 'idle' | 'closed'} */
  state = 'idle';

  /** Last seq we assigned to an outbound reliable message. */
  outSeq = 0;
  /** @type {{ seq: number, pkt: Packet }[]} unacknowledged outbound messages, from outHead on */
  #out = [];
  #outHead = 0;
  #outBytes = 0;

  /** Last seq accepted from the client. */
  inSeq = 0;
  /** Accepted messages not yet acknowledged to the client. */
  #unacked = 0;

  lastRecvAt = 0;
  lastPingAt = 0;
  lastActivityAt = 0;

  /** @type {Map<number, Pending>} */
  #pending = new Map();

  /**
   * @param {import('./server.js').Server} server
   * @param {import('./namespace.js').Namespace} nsp
   * @param {string} sid
   * @param {string} token
   */
  constructor(server, nsp, sid, token) {
    this.server = server;
    this.nsp = nsp;
    this.sid = sid;
    this.token = token;
    this.lastActivityAt = Date.now();
  }

  get closed() {
    return this.state === 'closed';
  }

  /** Number of unacknowledged outbound messages. */
  get bufferedCount() {
    return this.#out.length - this.#outHead;
  }

  get bufferedBytes() {
    return this.#outBytes;
  }

  // ---------------------------------------------------------------- transport

  /**
   * Attaches a WebSocket, sends WELCOME and retransmits unacknowledged messages.
   * @param {WebSocketConnection} ws
   * @param {number} helloAck
   * @param {boolean} resumed
   * @param {string} [reason] why a requested resume was not possible
   */
  attach(ws, helloAck, resumed, reason) {
    const old = this.ws;
    const wasIdle = this.state === 'idle';
    this.ws = ws;
    this.state = 'active';
    if (old) old.close(WsCode.REPLACED, 'transport replaced');
    const now = Date.now();
    this.lastRecvAt = now;
    this.lastPingAt = now;
    this.lastActivityAt = now;
    this.#onAck(helloAck);

    const opts = this.server.opts;
    const welcome = {
      sid: this.sid,
      token: this.token,
      resumed,
      ack: this.inSeq,
      pingInterval: opts.pingInterval,
      pingTimeout: opts.pingTimeout,
      sessionTimeout: opts.sessionTimeout,
      maxPayload: opts.maxPayload,
    };
    if (reason) welcome.reason = reason;
    this.#unacked = 0;

    ws.cork();
    this.#write(packControl([T.WELCOME, welcome]));
    for (let i = this.#outHead; i < this.#out.length; i++) this.#write(this.#out[i].pkt);
    ws.uncork();

    if (resumed && wasIdle) this.socket._lifecycle('resume');
  }

  /**
   * Called when a WebSocket closes.
   * @param {WebSocketConnection} ws
   * @param {string} reason
   */
  detach(ws, reason) {
    if (this.ws !== ws) return;
    this.ws = null;
    if (this.closed) return;
    this.state = 'idle';
    this.lastActivityAt = Date.now();
    this.socket._lifecycle('suspend', reason);
  }

  /** @param {Packet} pkt */
  #write(pkt) {
    this.ws?.send(pkt.binary, pkt.parts, pkt.size);
  }

  // ---------------------------------------------------------------- sending

  /**
   * Sends a reliable message.
   * @param {number} type EVENT, REQUEST, REPLY or FAIL
   * @param {Prepared} prepared
   * @returns {number} its seq, or 0 if the session is closed
   */
  sendReliable(type, prepared) {
    if (this.closed) return 0;
    const seq = ++this.outSeq;
    const pkt = pack(type, seq, prepared);
    this.#out.push({ seq, pkt });
    this.#outBytes += pkt.size;
    const opts = this.server.opts;
    if (this.bufferedCount > opts.maxBufferedMessages || this.#outBytes > opts.maxBufferedBytes) {
      this.terminate(CloseCode.POLICY, 'buffer overflow', LostReason.OVERFLOW);
      return 0;
    }
    this.#write(pkt);
    return seq;
  }

  /**
   * Sends a volatile message if a transport can take it right now.
   * @param {Prepared} prepared `[name, ...args]`
   * @returns {boolean}
   */
  sendVolatile(prepared) {
    const ws = this.ws;
    if (!ws || this.closed || ws.bufferedAmount > this.server.opts.maxPayload) return false;
    this.#write(pack(T.VOLATILE, null, prepared));
    return true;
  }

  /**
   * Sends an event.
   * @param {string} name
   * @param {unknown[]} args
   */
  event(name, args) {
    return this.sendReliable(T.EVENT, prepare([name, ...args], this.server.opts.maxPayload));
  }

  /**
   * Sends a request to the client.
   * @param {string} name
   * @param {unknown[]} args
   * @param {number} timeout ms, 0 for none
   * @param {(err: Error | null, args?: unknown[]) => void} cb
   */
  request(name, args, timeout, cb) {
    if (this.closed) {
      queueMicrotask(() => cb(new SessionLostError()));
      return;
    }
    const prepared = prepare([name, ...args], this.server.opts.maxPayload);
    const seq = this.outSeq + 1;
    /** @type {Pending} */
    const entry = { cb, timer: null };
    if (timeout > 0) {
      entry.timer = setTimeout(() => {
        if (this.#pending.delete(seq)) cb(new TimeoutError());
      }, timeout);
    }
    this.#pending.set(seq, entry);
    this.sendReliable(T.REQUEST, prepared);
  }

  /**
   * Answers a client request.
   * @param {number} reqSeq
   * @param {unknown[]} args
   */
  reply(reqSeq, args) {
    if (this.closed) return;
    let prepared;
    try {
      prepared = prepare([reqSeq, ...args], this.server.opts.maxPayload);
    } catch (err) {
      this.server._reportError(err, this.socket, 'reply');
      prepared = prepare([reqSeq, { code: FailCode.INTERNAL, message: 'reply too large' }], Infinity);
      this.sendReliable(T.FAIL, prepared);
      return;
    }
    this.sendReliable(T.REPLY, prepared);
  }

  /**
   * Fails a client request.
   * @param {number} reqSeq
   * @param {{ code: string, message?: string, data?: unknown }} failure
   */
  fail(reqSeq, failure) {
    if (this.closed) return;
    let prepared;
    try {
      prepared = prepare([reqSeq, failure], this.server.opts.maxPayload);
    } catch {
      prepared = prepare([reqSeq, { code: failure.code, message: failure.message }], Infinity);
    }
    this.sendReliable(T.FAIL, prepared);
  }

  /** @param {unknown[]} msg */
  #sendControl(msg) {
    this.#write(packControl(msg));
  }

  // ---------------------------------------------------------------- receiving

  /**
   * Handles a message received on the attached WebSocket after WELCOME.
   * @param {unknown[]} msg validated message
   * @param {WebSocketConnection} ws
   */
  receive(msg, ws) {
    if (this.ws !== ws || this.closed) return;
    this.lastRecvAt = Date.now();
    const type = msg[0];
    switch (type) {
      case T.EVENT:
      case T.REQUEST:
      case T.REPLY:
      case T.FAIL: {
        const seq = /** @type {number} */ (msg[1]);
        if (seq <= this.inSeq) {
          this.#scheduleAck();
          return;
        }
        if (seq !== this.inSeq + 1) {
          ws.close(WsCode.SEQ_GAP, 'sequence gap');
          return;
        }
        this.inSeq = seq;
        this.#scheduleAck();
        this.#dispatch(msg);
        return;
      }
      case T.VOLATILE:
        this.socket._onEvent(/** @type {string} */ (msg[1]), msg.slice(2));
        return;
      case T.ACK:
      case T.PONG:
        this.#onAck(/** @type {number} */ (msg[1]));
        return;
      case T.PING:
        this.#onAck(/** @type {number} */ (msg[1]));
        if (!this.closed) {
          this.#sendControl([T.PONG, this.inSeq]);
          this.#unacked = 0;
        }
        return;
      case T.CLOSE: {
        const code = /** @type {number} */ (msg[1]);
        const reason = code === CloseCode.NORMAL
          ? 'client namespace disconnect'
          : `client close: ${msg[2] || code}`;
        this.terminate(null, reason);
        return;
      }
      default:
        this.protocolError(`unexpected message type ${type}`);
    }
  }

  /** @param {unknown[]} msg */
  #dispatch(msg) {
    const socket = this.socket;
    switch (msg[0]) {
      case T.EVENT:
        socket._onEvent(/** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REQUEST:
        socket._onRequest(/** @type {number} */ (msg[1]), /** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REPLY:
        this.#answer(/** @type {number} */ (msg[2]), null, msg.slice(3));
        return;
      case T.FAIL: {
        const f = /** @type {{ code: string, message?: string, data?: unknown }} */ (msg[3]);
        this.#answer(
          /** @type {number} */ (msg[2]),
          new RemoteError(typeof f.message === 'string' ? f.message : f.code, f.data, f.code),
        );
      }
    }
  }

  #answer(reqSeq, err, args) {
    const entry = this.#pending.get(reqSeq);
    if (!entry) return;
    this.#pending.delete(reqSeq);
    if (entry.timer) clearTimeout(entry.timer);
    try {
      entry.cb(err, args);
    } catch (e) {
      this.server._reportError(e, this.socket, 'ack callback');
    }
  }

  /** @param {number} n */
  #onAck(n) {
    if (n > this.outSeq) {
      this.protocolError(`ack ${n} beyond last sent seq ${this.outSeq}`);
      return;
    }
    const out = this.#out;
    let head = this.#outHead;
    while (head < out.length && out[head].seq <= n) {
      this.#outBytes -= out[head].pkt.size;
      out[head] = undefined;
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

  #scheduleAck() {
    if (++this.#unacked >= this.server.opts.ackThreshold) this.flushAck();
    else this.server._queueAck(this);
  }

  /** Sends a pending ACK, if any. */
  flushAck() {
    if (this.#unacked === 0 || !this.ws || this.closed) return;
    this.#unacked = 0;
    this.#sendControl([T.ACK, this.inSeq]);
  }

  // ---------------------------------------------------------------- lifecycle

  /**
   * Periodic housekeeping: heartbeat, liveness, expiry.
   * @param {number} now
   */
  tick(now) {
    if (this.closed) return;
    const opts = this.server.opts;
    if (this.ws) {
      if (now - this.lastRecvAt > opts.pingInterval + opts.pingTimeout) {
        const ws = this.ws;
        ws.terminate();
        this.detach(ws, 'ping timeout');
      } else if (now - this.lastPingAt >= opts.pingInterval) {
        this.lastPingAt = now;
        this.#unacked = 0;
        this.#sendControl([T.PING, this.inSeq]);
      }
    } else if (now - this.lastActivityAt > opts.sessionTimeout) {
      this.terminate(null, 'session timeout', LostReason.EXPIRED);
    }
  }

  /**
   * Terminates the session on a protocol violation.
   * @param {string} message
   */
  protocolError(message) {
    this.terminate(CloseCode.PROTOCOL, `protocol error: ${message}`);
  }

  /**
   * Ends the session.
   * @param {number | null} code CLOSE code to send to the client, null to send none
   * @param {string} reason
   * @param {string} [lostReason] remembered to answer a later resume attempt
   */
  terminate(code, reason, lostReason) {
    if (this.closed) return;
    this.state = 'closed';
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      if (code !== null) {
        const pkt = packControl([T.CLOSE, code, reason]);
        ws.send(pkt.binary, pkt.parts, pkt.size);
      }
      ws.close(WsCode.NORMAL, '');
    }
    this.#out = [];
    this.#outHead = 0;
    this.#outBytes = 0;
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const p of pending) {
      if (p.timer) clearTimeout(p.timer);
      try {
        p.cb(new SessionLostError());
      } catch (e) {
        this.server._reportError(e, this.socket, 'ack callback');
      }
    }
    this.server._forget(this, lostReason);
    this.socket._onClose(reason);
  }
}
