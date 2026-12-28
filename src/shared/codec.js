// Message encoding/decoding (PROTOCOL.md §3.1). Uses only web-standard APIs, so it runs
// unchanged in Node and in browsers.

import { BINARY_FORMAT_JSON, BIN_KEY, MAX_SEQ, T } from './constants.js';
import { ProtocolError } from './errors.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

const MAX_DEPTH = 1000;

/**
 * @param {unknown} v
 * @returns {v is ArrayBuffer | ArrayBufferView}
 */
export function isBinary(v) {
  return v instanceof ArrayBuffer || ArrayBuffer.isView(v);
}

/**
 * @param {ArrayBuffer | ArrayBufferView} v
 * @returns {Uint8Array}
 */
export function toBytes(v) {
  if (v instanceof Uint8Array) return v;
  if (v instanceof ArrayBuffer) return new Uint8Array(v);
  return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
}

/**
 * Whether a value contains binary data at any depth.
 * @param {unknown} v
 * @returns {boolean}
 */
export function hasBinary(v, depth = 0) {
  if (v === null || typeof v !== 'object') return false;
  if (isBinary(v)) return true;
  // A cycle: JSON.stringify will report it.
  if (depth > MAX_DEPTH) return false;
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++) if (hasBinary(v[i], depth + 1)) return true;
    return false;
  }
  if (typeof v.toJSON === 'function') return hasBinary(v.toJSON(), depth + 1);
  for (const k in v) {
    if (Object.hasOwn(v, k) && hasBinary(v[k], depth + 1)) return true;
  }
  return false;
}

/** Copies `v`, replacing binary values with placeholders and collecting them in `atts`. */
function strip(v, atts, depth = 0) {
  if (v === null || typeof v !== 'object') return v;
  if (isBinary(v)) {
    atts.push(toBytes(v));
    return { [BIN_KEY]: atts.length - 1 };
  }
  if (depth > MAX_DEPTH) throw new TypeError('value is too deep or circular');
  if (Array.isArray(v)) return v.map((x) => strip(x, atts, depth + 1));
  if (typeof v.toJSON === 'function') return strip(v.toJSON(), atts, depth + 1);
  const out = {};
  for (const k of Object.keys(v)) out[k] = strip(v[k], atts, depth + 1);
  return out;
}

/**
 * The part of a message after its per-recipient prefix (`[type,` or `[type,seq,`), serialized
 * once and shared by every recipient of a broadcast (PROTOCOL.md §12).
 *
 * @typedef {{ binary: false, text: string } |
 *           { binary: true, text: string, atts: Uint8Array[] }} Tail
 *
 * `text` is the JSON of `values` without the leading `[`.
 */

/**
 * @param {unknown[]} values non-empty list: `[name, ...args]` or `[reqSeq, ...args]`
 * @returns {Tail}
 */
export function prepareTail(values) {
  let binary = false;
  for (let i = 0; i < values.length; i++) {
    if (hasBinary(values[i])) {
      binary = true;
      break;
    }
  }
  if (!binary) return { binary: false, text: JSON.stringify(values).slice(1) };
  const atts = [];
  const stripped = values.map((v) => strip(v, atts));
  return { binary: true, text: JSON.stringify(stripped).slice(1), atts };
}

/**
 * @param {number} type
 * @param {number | null} seq
 * @returns {string}
 */
export function prefixOf(type, seq) {
  return seq === null ? `[${type},` : `[${type},${seq},`;
}

/** Size in bytes of the attachment records of a binary message. */
export function attachmentsSize(atts) {
  let n = 0;
  for (const a of atts) n += 4 + a.byteLength;
  return n;
}

/**
 * Builds a whole message from a prefix and a tail.
 * @param {number} type
 * @param {number | null} seq
 * @param {Tail} tail
 * @returns {string | Uint8Array}
 */
export function encodeWithTail(type, seq, tail) {
  const json = prefixOf(type, seq) + tail.text;
  if (!tail.binary) return json;
  const jsonBytes = encoder.encode(json);
  const out = new Uint8Array(5 + jsonBytes.byteLength + attachmentsSize(tail.atts));
  const view = new DataView(out.buffer);
  out[0] = BINARY_FORMAT_JSON;
  view.setUint32(1, jsonBytes.byteLength);
  out.set(jsonBytes, 5);
  let off = 5 + jsonBytes.byteLength;
  for (const a of tail.atts) {
    view.setUint32(off, a.byteLength);
    out.set(a, off + 4);
    off += 4 + a.byteLength;
  }
  return out;
}

/**
 * Encodes a whole message. Text form unless it contains binary data.
 * @param {unknown[]} msg
 * @returns {string | Uint8Array}
 */
export function encode(msg) {
  return encodeWithTail(msg[0], null, prepareTail(msg.slice(1)));
}

/**
 * Size of an encoded message in bytes.
 * @param {string | Uint8Array} data
 */
export function byteLength(data) {
  return typeof data === 'string' ? utf8Length(data) : data.byteLength;
}

const NON_ASCII = /[^\u0000-\u007f]/;

/** UTF-8 byte length of a string without allocating. */
export function utf8Length(s) {
  if (!NON_ASCII.test(s)) return s.length; // the common case, ~3x faster than the loop
  let n = s.length;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x80) continue;
    if (c < 0x800) n += 1;
    else if (c >= 0xd800 && c <= 0xdbff && i + 1 < s.length) {
      const d = s.charCodeAt(i + 1);
      if (d >= 0xdc00 && d <= 0xdfff) {
        n += 2; // 4 bytes for 2 UTF-16 units
        i++;
      } else n += 2;
    } else n += 2;
  }
  return n;
}

/**
 * Decodes and validates a message.
 * @param {string | ArrayBuffer | ArrayBufferView} data
 * @param {(bytes: Uint8Array) => unknown} [wrapBinary] converts attachments (default: Uint8Array view)
 * @returns {unknown[]}
 * @throws {ProtocolError}
 */
export function decode(data, wrapBinary = (b) => b) {
  if (typeof data === 'string') return validate(parseJson(data));
  const bytes = toBytes(data);
  if (bytes.byteLength < 5 || bytes[0] !== BINARY_FORMAT_JSON) {
    throw new ProtocolError('unknown binary format');
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const jsonLen = view.getUint32(1);
  if (5 + jsonLen > bytes.byteLength) throw new ProtocolError('truncated binary message');
  let json;
  try {
    json = decoder.decode(bytes.subarray(5, 5 + jsonLen));
  } catch {
    throw new ProtocolError('invalid UTF-8');
  }
  const msg = validate(parseJson(json));
  const atts = [];
  let off = 5 + jsonLen;
  while (off < bytes.byteLength) {
    if (off + 4 > bytes.byteLength) throw new ProtocolError('truncated attachment header');
    const len = view.getUint32(off);
    off += 4;
    if (off + len > bytes.byteLength) throw new ProtocolError('truncated attachment');
    atts.push(wrapBinary(bytes.subarray(off, off + len)));
    off += len;
  }
  const start = argsStart(msg[0]);
  if (start < 0) {
    if (atts.length) throw new ProtocolError('attachments in a message without arguments');
    return msg;
  }
  const used = new Uint8Array(atts.length);
  for (let i = start; i < msg.length; i++) msg[i] = fill(msg[i], atts, used, 0);
  for (let i = 0; i < used.length; i++) {
    if (!used[i]) throw new ProtocolError(`attachment ${i} is not referenced`);
  }
  return msg;
}

/**
 * Reassembles the message carried by fragments (PROTOCOL.md §3.2).
 * @param {Uint8Array[]} parts data of the fragments, without their format bytes
 * @param {number} size total size
 * @returns {string | Uint8Array} the encoded message, for `decode`
 * @throws {ProtocolError}
 */
export function joinFragments(parts, size) {
  const bytes = joinBytes(parts, size);
  if (bytes[0] === BINARY_FORMAT_JSON) return bytes;
  try {
    return decoder.decode(bytes);
  } catch {
    throw new ProtocolError('invalid UTF-8');
  }
}

/**
 * @param {Uint8Array[]} parts
 * @param {number} size total size
 */
export function joinBytes(parts, size) {
  const out = new Uint8Array(size);
  let off = 0;
  for (const p of parts) {
    out.set(p, off);
    off += p.byteLength;
  }
  return out;
}

function parseJson(text) {
  try {
    return JSON.parse(text);
  } catch {
    throw new ProtocolError('malformed JSON');
  }
}

/** Index of the first application argument, or -1 for messages without arguments. */
function argsStart(type) {
  switch (type) {
    case T.EVENT:
    case T.REQUEST:
    case T.REPLY:
    case T.FAIL:
      return 3;
    case T.VOLATILE:
      return 2;
    default:
      return -1;
  }
}

/** Replaces placeholders in a freshly parsed JSON value with attachments. */
function fill(v, atts, used, depth) {
  if (v === null || typeof v !== 'object') return v;
  if (depth > MAX_DEPTH) throw new ProtocolError('message is too deep');
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++) v[i] = fill(v[i], atts, used, depth + 1);
    return v;
  }
  const keys = Object.keys(v);
  if (keys.length === 1 && keys[0] === BIN_KEY) {
    const i = v[BIN_KEY];
    if (!Number.isInteger(i) || i < 0 || i >= atts.length) {
      throw new ProtocolError('bad attachment placeholder');
    }
    if (used[i]) throw new ProtocolError(`attachment ${i} is referenced twice`);
    used[i] = 1;
    return atts[i];
  }
  for (const k of keys) v[k] = fill(v[k], atts, used, depth + 1);
  return v;
}

const isSeq = (v) => Number.isInteger(v) && v >= 1 && v <= MAX_SEQ;
const isAck = (v) => Number.isInteger(v) && v >= 0 && v <= MAX_SEQ;
const isName = (v) => typeof v === 'string' && v.length > 0;
const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

/**
 * Checks the structure of a decoded message (PROTOCOL.md §4).
 * @param {unknown} msg
 * @returns {unknown[]}
 * @throws {ProtocolError}
 */
export function validate(msg) {
  if (!Array.isArray(msg) || msg.length === 0) throw new ProtocolError('message is not an array');
  let ok;
  switch (msg[0]) {
    case T.HELLO:
    case T.WELCOME:
    case T.ERROR:
      ok = msg.length === 2 && isObject(msg[1]);
      break;
    case T.EVENT:
    case T.REQUEST:
      ok = msg.length >= 3 && isSeq(msg[1]) && isName(msg[2]);
      break;
    case T.REPLY:
      ok = msg.length >= 3 && isSeq(msg[1]) && isSeq(msg[2]);
      break;
    case T.FAIL:
      ok = msg.length === 4 && isSeq(msg[1]) && isSeq(msg[2]) && isObject(msg[3]) &&
        typeof msg[3].code === 'string';
      break;
    case T.VOLATILE:
      ok = msg.length >= 2 && isName(msg[1]);
      break;
    case T.ACK:
    case T.PING:
    case T.PONG:
      ok = msg.length === 2 && isAck(msg[1]);
      break;
    case T.CLOSE:
      ok = msg.length === 3 && Number.isInteger(msg[1]) && typeof msg[2] === 'string';
      break;
    default:
      throw new ProtocolError(`unknown message type ${JSON.stringify(msg[0])}`);
  }
  if (!ok) throw new ProtocolError(`malformed message of type ${msg[0]}`);
  return msg;
}

// ---------------------------------------------------------------- HTTP batches (PROTOCOL.md §3.3)

/**
 * Builds an HTTP batch body from encoded messages: a JSON array when all are text, otherwise
 * binary records `kind (u8) | length (u32 BE) | bytes`.
 * @param {(string | Uint8Array)[]} items encoded messages
 * @returns {{ body: string | Uint8Array, binary: boolean }}
 */
export function encodeBatch(items) {
  if (items.every((m) => typeof m === 'string')) {
    return { body: `[${items.join(',')}]`, binary: false };
  }
  const parts = items.map((m) => (typeof m === 'string' ? encoder.encode(m) : m));
  let size = 0;
  for (const p of parts) size += 5 + p.byteLength;
  const out = new Uint8Array(size);
  const view = new DataView(out.buffer);
  let off = 0;
  for (let i = 0; i < parts.length; i++) {
    out[off] = typeof items[i] === 'string' ? 0x00 : 0x01;
    view.setUint32(off + 1, parts[i].byteLength);
    out.set(parts[i], off + 5);
    off += 5 + parts[i].byteLength;
  }
  return { body: out, binary: true };
}

/**
 * Parses an HTTP batch body.
 * @param {string | ArrayBuffer | ArrayBufferView} data text body (JSON) or binary records
 * @param {(bytes: Uint8Array) => unknown} [wrapBinary]
 * @returns {unknown[][]}
 * @throws {ProtocolError}
 */
export function decodeBatch(data, wrapBinary) {
  if (typeof data === 'string') {
    const list = parseJson(data);
    if (!Array.isArray(list)) throw new ProtocolError('batch is not an array');
    return list.map((m) => validate(m));
  }
  const bytes = toBytes(data);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const out = [];
  let off = 0;
  while (off < bytes.byteLength) {
    if (off + 5 > bytes.byteLength) throw new ProtocolError('truncated batch record');
    const kind = bytes[off];
    const len = view.getUint32(off + 1);
    off += 5;
    if (off + len > bytes.byteLength) throw new ProtocolError('truncated batch record');
    const rec = bytes.subarray(off, off + len);
    off += len;
    if (kind === 0x00) {
      let text;
      try {
        text = decoder.decode(rec);
      } catch {
        throw new ProtocolError('invalid UTF-8');
      }
      out.push(decode(text));
    } else if (kind === 0x01) {
      out.push(decode(rec, wrapBinary));
    } else {
      throw new ProtocolError('unknown batch record kind');
    }
  }
  return out;
}
