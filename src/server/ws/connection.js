// Server side of an RFC 6455 WebSocket connection: frame parser and writer.
// No extensions are negotiated, so RSV bits must be zero.

import { isUtf8 } from 'node:buffer';
import { WsCode } from '../../shared/constants.js';

const OP_CONT = 0x0;
const OP_TEXT = 0x1;
const OP_BINARY = 0x2;
const OP_CLOSE = 0x8;
const OP_PING = 0x9;
const OP_PONG = 0xa;

/** Payloads up to this size are copied into one buffer with the frame header. */
const COALESCE_LIMIT = 512;
/** Leading parts up to this size (the per-recipient prefix) are merged into the header. */
const SMALL_PART = 64;
/** How long to wait for the peer's close frame before destroying the socket. */
const CLOSE_TIMEOUT = 3000;

const EMPTY = Buffer.alloc(0);

const S_HEADER = 0;
const S_LEN16 = 1;
const S_LEN64 = 2;
const S_MASK = 3;
const S_PAYLOAD = 4;

/**
 * @typedef {object} ConnectionHandlers
 * @property {(data: Buffer, isBinary: boolean) => void} onMessage
 * @property {(code: number, reason: string) => void} onClose called once
 * @property {() => void} [onProgress] an incomplete message keeps arriving; called at most every
 *   `progressInterval` ms, and only when data arrives
 */

export class WebSocketConnection {
  /** @type {import('node:net').Socket} */
  #socket;
  #maxPayload;
  /** @type {ConnectionHandlers} */
  #h;

  /** @type {Buffer[]} */
  #chunks = [];
  #buffered = 0;

  #state = S_HEADER;
  #fin = false;
  #opcode = 0;
  #payloadLen = 0;
  /** @type {Buffer | null} */
  #mask = null;

  /** Opcode of the fragmented message being assembled, 0 when none. */
  #msgOpcode = 0;
  /** @type {Buffer[]} */
  #fragments = [];
  #msgLen = 0;

  #closeSent = false;
  #closeReceived = false;
  #closed = false;
  #closeCode = WsCode.ABNORMAL;
  #closeReason = '';
  /** @type {NodeJS.Timeout | null} */
  #closeTimer = null;
  /** The socket is corked until the end of the current tick (see #writeFrame). */
  #tickCorked = false;

  /** When the last bytes were received, whether or not they completed a message. */
  lastDataAt = Date.now();
  #progressInterval;
  /** Start of the current `onProgress` period, 0 while no message is incomplete. */
  #progressAt = 0;

  /**
   * @param {import('node:net').Socket} socket
   * @param {Buffer} head bytes received after the upgrade request
   * @param {{ maxPayload: number, progressInterval?: number }} opts
   * @param {ConnectionHandlers} handlers
   */
  constructor(socket, head, opts, handlers) {
    this.#socket = socket;
    this.#maxPayload = opts.maxPayload;
    this.#progressInterval = opts.progressInterval ?? 1000;
    this.#h = handlers;
    socket.setNoDelay(true);
    socket.setTimeout(0);
    // Back into the stream: handlers must not run before the constructor returns.
    if (head && head.length) socket.unshift(head);
    socket.on('data', (chunk) => this.#onData(chunk));
    socket.on('error', () => {});
    socket.on('end', () => socket.end());
    socket.on('close', () => this.#onSocketClose());
  }

  /** Bytes queued for writing in the socket. */
  get bufferedAmount() {
    return this.#socket.writableLength;
  }

  /** Whether data messages can still be sent. */
  get open() {
    return !this.#closeSent && !this.#closed;
  }

  get remoteAddress() {
    return this.#socket.remoteAddress;
  }

  /**
   * Sends a data message.
   * @param {boolean} binary
   * @param {Buffer[]} parts payload pieces, written in order
   * @param {number} size total payload size
   * @returns {boolean} false when not sent (closing/closed)
   */
  send(binary, parts, size) {
    if (!this.open) return false;
    this.#writeFrame(binary ? OP_BINARY : OP_TEXT, parts, size);
    return true;
  }

  /** @param {string} text */
  sendText(text) {
    const buf = Buffer.from(text);
    return this.send(false, [buf], buf.length);
  }

  /** Batches several sends into one write syscall. */
  cork() {
    this.#socket.cork();
  }

  uncork() {
    this.#socket.uncork();
  }

  /**
   * Starts the closing handshake.
   * @param {number} [code]
   * @param {string} [reason]
   */
  close(code = WsCode.NORMAL, reason = '') {
    if (this.#closeSent || this.#closed) return;
    this.#closeSent = true;
    let payload = EMPTY;
    if (code !== WsCode.NO_STATUS) {
      let r = Buffer.from(reason);
      if (r.length > 123) r = r.subarray(0, 123);
      payload = Buffer.allocUnsafe(2 + r.length);
      payload.writeUInt16BE(code, 0);
      r.copy(payload, 2);
    }
    if (!this.#closeReceived) {
      this.#closeCode = code;
      this.#closeReason = reason;
    }
    this.#writeFrame(OP_CLOSE, [payload], payload.length);
    if (this.#closeReceived) {
      this.#socket.end();
    } else {
      this.#closeTimer = setTimeout(() => this.#socket.destroy(), CLOSE_TIMEOUT);
      this.#closeTimer.unref();
    }
  }

  /** Destroys the TCP connection immediately. */
  terminate() {
    this.#socket.destroy();
  }

  #writeFrame(opcode, parts, size) {
    const socket = this.#socket;
    // Everything written in one tick leaves in one writev syscall instead of one per frame.
    if (!this.#tickCorked) {
      this.#tickCorked = true;
      socket.cork();
      process.nextTick(this.#tickUncork);
    }
    const hl = size < 126 ? 2 : size < 65536 ? 4 : 10;
    // the header plus the parts copied next to it: all of a small frame, otherwise only the
    // small leading parts (a broadcast's shared tail is written by reference, never copied)
    let k = parts.length;
    let headSize = hl + size;
    if (size > COALESCE_LIMIT) {
      k = 0;
      headSize = hl;
      while (k < parts.length && parts[k].length <= SMALL_PART) headSize += parts[k++].length;
    }
    const head = Buffer.allocUnsafe(headSize);
    head[0] = 0x80 | opcode;
    if (hl === 2) {
      head[1] = size;
    } else if (hl === 4) {
      head[1] = 126;
      head.writeUInt16BE(size, 2);
    } else {
      head[1] = 127;
      head.writeUInt32BE(Math.floor(size / 0x100000000), 2);
      head.writeUInt32BE(size >>> 0, 6);
    }
    let off = hl;
    for (let i = 0; i < k; i++) {
      head.set(parts[i], off);
      off += parts[i].length;
    }
    socket.write(head);
    for (let i = k; i < parts.length; i++) socket.write(parts[i]);
  }

  #tickUncork = () => {
    this.#tickCorked = false;
    this.#socket.uncork();
  };

  /** Fails the connection (RFC 6455 §7.1.7): close frame, then TCP close without waiting. */
  #fail(code, reason) {
    this.#chunks = [];
    this.#buffered = 0;
    this.#fragments = [];
    this.close(code, reason);
    this.#socket.end();
  }

  #onData(chunk) {
    if (this.#closed || this.#closeReceived) return;
    const now = Date.now();
    this.lastDataAt = now;
    this.#chunks.push(chunk);
    this.#buffered += chunk.length;
    this.#parse();
    if (this.#state === S_HEADER && this.#buffered === 0 && this.#msgOpcode === 0) {
      this.#progressAt = 0;
    } else if (this.#progressAt === 0) {
      this.#progressAt = now;
    } else if (now - this.#progressAt >= this.#progressInterval && this.open) {
      this.#progressAt = now;
      this.#h.onProgress?.();
    }
  }

  /** Removes `n` buffered bytes and returns them as one buffer. */
  #take(n) {
    this.#buffered -= n;
    const first = this.#chunks[0];
    if (first.length === n) {
      this.#chunks.shift();
      return first;
    }
    if (first.length > n) {
      this.#chunks[0] = first.subarray(n);
      return first.subarray(0, n);
    }
    const out = Buffer.allocUnsafe(n);
    let off = 0;
    while (off < n) {
      const c = this.#chunks[0];
      const k = Math.min(c.length, n - off);
      c.copy(out, off, 0, k);
      if (k === c.length) this.#chunks.shift();
      else this.#chunks[0] = c.subarray(k);
      off += k;
    }
    return out;
  }

  #parse() {
    while (!this.#closeReceived && !this.#closed) {
      switch (this.#state) {
        case S_HEADER: {
          if (this.#buffered < 2) return;
          const b = this.#take(2);
          if (b[0] & 0x70) return this.#fail(WsCode.PROTOCOL_ERROR, 'RSV bits set');
          this.#fin = (b[0] & 0x80) !== 0;
          this.#opcode = b[0] & 0x0f;
          if ((b[1] & 0x80) === 0) return this.#fail(WsCode.PROTOCOL_ERROR, 'unmasked frame');
          const len = b[1] & 0x7f;
          if (!this.#checkOpcode(len)) return;
          if (len === 126) this.#state = S_LEN16;
          else if (len === 127) this.#state = S_LEN64;
          else {
            this.#payloadLen = len;
            if (!this.#checkSize()) return;
            this.#state = S_MASK;
          }
          break;
        }
        case S_LEN16:
          if (this.#buffered < 2) return;
          this.#payloadLen = this.#take(2).readUInt16BE(0);
          if (!this.#checkSize()) return;
          this.#state = S_MASK;
          break;
        case S_LEN64: {
          if (this.#buffered < 8) return;
          const b = this.#take(8);
          const hi = b.readUInt32BE(0);
          if (hi > 0x1fffff) return this.#fail(WsCode.TOO_BIG, 'frame too large');
          this.#payloadLen = hi * 0x100000000 + b.readUInt32BE(4);
          if (!this.#checkSize()) return;
          this.#state = S_MASK;
          break;
        }
        case S_MASK:
          if (this.#buffered < 4) return;
          this.#mask = Buffer.from(this.#take(4));
          this.#state = S_PAYLOAD;
          break;
        case S_PAYLOAD: {
          if (this.#buffered < this.#payloadLen) return;
          const payload = this.#payloadLen ? this.#take(this.#payloadLen) : EMPTY;
          unmask(payload, this.#mask);
          this.#state = S_HEADER;
          this.#onFrame(payload);
          break;
        }
      }
    }
  }

  /** Validates the opcode of a frame header; returns false after failing the connection. */
  #checkOpcode(len) {
    const op = this.#opcode;
    if (op >= 0x8) {
      if (op > OP_PONG) return this.#fail(WsCode.PROTOCOL_ERROR, 'unknown opcode'), false;
      if (!this.#fin) return this.#fail(WsCode.PROTOCOL_ERROR, 'fragmented control frame'), false;
      if (len > 125) return this.#fail(WsCode.PROTOCOL_ERROR, 'control frame too large'), false;
      return true;
    }
    if (op === OP_CONT) {
      if (!this.#msgOpcode) return this.#fail(WsCode.PROTOCOL_ERROR, 'unexpected continuation'), false;
      return true;
    }
    if (op === OP_TEXT || op === OP_BINARY) {
      if (this.#msgOpcode) return this.#fail(WsCode.PROTOCOL_ERROR, 'expected continuation'), false;
      return true;
    }
    this.#fail(WsCode.PROTOCOL_ERROR, 'unknown opcode');
    return false;
  }

  #checkSize() {
    if (this.#opcode >= 0x8) return true;
    if (this.#msgLen + this.#payloadLen > this.#maxPayload) {
      this.#fail(WsCode.TOO_BIG, 'message too large');
      return false;
    }
    return true;
  }

  #onFrame(payload) {
    const op = this.#opcode;
    if (op === OP_PING) {
      if (this.open) this.#writeFrame(OP_PONG, [payload], payload.length);
      return;
    }
    if (op === OP_PONG) return;
    if (op === OP_CLOSE) return this.#onCloseFrame(payload);

    if (op !== OP_CONT) this.#msgOpcode = op;
    this.#fragments.push(payload);
    this.#msgLen += payload.length;
    if (!this.#fin) return;

    const data = this.#fragments.length === 1
      ? this.#fragments[0]
      : Buffer.concat(this.#fragments, this.#msgLen);
    const binary = this.#msgOpcode === OP_BINARY;
    this.#fragments = [];
    this.#msgLen = 0;
    this.#msgOpcode = 0;
    if (!binary && !isUtf8(data)) return this.#fail(WsCode.INVALID_DATA, 'invalid UTF-8');
    if (this.#closeSent) return;
    this.#h.onMessage(data, binary);
  }

  #onCloseFrame(payload) {
    let code = WsCode.NO_STATUS;
    let reason = '';
    if (payload.length === 1) return this.#fail(WsCode.PROTOCOL_ERROR, 'bad close frame');
    if (payload.length >= 2) {
      code = payload.readUInt16BE(0);
      if (!isValidCloseCode(code)) return this.#fail(WsCode.PROTOCOL_ERROR, 'bad close code');
      const r = payload.subarray(2);
      if (!isUtf8(r)) return this.#fail(WsCode.PROTOCOL_ERROR, 'bad close reason');
      reason = r.toString();
    }
    this.#closeReceived = true;
    if (!this.#closeSent) {
      this.#closeCode = code;
      this.#closeReason = reason;
      this.close(code === WsCode.NO_STATUS ? WsCode.NORMAL : code, '');
    } else {
      this.#socket.end();
    }
  }

  #onSocketClose() {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#closeTimer) clearTimeout(this.#closeTimer);
    this.#chunks = [];
    this.#fragments = [];
    this.#h.onClose(this.#closeCode, this.#closeReason);
  }
}

function isValidCloseCode(code) {
  return (
    (code >= 1000 && code <= 1003) ||
    (code >= 1007 && code <= 1014) ||
    (code >= 3000 && code <= 4999)
  );
}

/** XORs `buf` in place with the 4-byte mask. */
function unmask(buf, mask) {
  const len = buf.length;
  if (len === 0) return;
  let i = 0;
  // Word-at-a-time when the buffer is aligned for 32-bit access.
  if (len >= 64 && (buf.byteOffset & 3) === 0) {
    const words = new Uint32Array(buf.buffer, buf.byteOffset, len >>> 2);
    const m = new Uint32Array(mask.buffer.slice(mask.byteOffset, mask.byteOffset + 4))[0];
    for (let w = 0; w < words.length; w++) words[w] ^= m;
    i = words.length << 2;
  }
  for (; i < len; i++) buf[i] ^= mask[i & 3];
}
