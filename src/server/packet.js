// Server-side message packing into Buffers. A broadcast payload is serialized once
// (`prepare`) and shared by every recipient; only the `[type,seq,` prefix is per-recipient
// (PROTOCOL.md §12).

import { prepareTail, prefixOf } from '../shared/codec.js';
import { BINARY_FORMAT_JSON } from '../shared/constants.js';

/**
 * @typedef {object} Prepared shared, immutable part of a message
 * @property {boolean} binary
 * @property {Buffer} tail UTF-8 JSON tail (without the leading `[`)
 * @property {Buffer[]} atts attachment records: length headers and data, interleaved
 * @property {number} attSize
 */

/**
 * @typedef {object} Packet a ready-to-send message
 * @property {boolean} binary
 * @property {Buffer[]} parts
 * @property {number} size
 */

/** Upper bound of the per-recipient prefix and binary header size. */
const PREFIX_MAX = 48;

/**
 * @param {unknown[]} values `[name, ...args]`, `[reqSeq, ...args]` or `[reqSeq, failure]`
 * @param {number} maxPayload
 * @returns {Prepared}
 * @throws {RangeError} when the message would exceed maxPayload
 */
export function prepare(values, maxPayload) {
  const t = prepareTail(values);
  const tail = Buffer.from(t.text);
  /** @type {Prepared} */
  let p;
  if (!t.binary) {
    p = { binary: false, tail, atts: [], attSize: 0 };
  } else {
    const atts = [];
    let attSize = 0;
    for (const a of t.atts) {
      const h = Buffer.allocUnsafe(4);
      h.writeUInt32BE(a.byteLength, 0);
      atts.push(h, Buffer.from(a.buffer, a.byteOffset, a.byteLength));
      attSize += 4 + a.byteLength;
    }
    p = { binary: true, tail, atts, attSize };
  }
  if (tail.length + p.attSize + PREFIX_MAX > maxPayload) {
    throw new RangeError(`message exceeds maxPayload (${maxPayload} bytes)`);
  }
  return p;
}

/**
 * @param {number} type
 * @param {number | null} seq
 * @param {Prepared} p
 * @returns {Packet}
 */
export function pack(type, seq, p) {
  const prefix = Buffer.from(prefixOf(type, seq), 'latin1');
  if (!p.binary) {
    return { binary: false, parts: [prefix, p.tail], size: prefix.length + p.tail.length };
  }
  const head = Buffer.allocUnsafe(5 + prefix.length);
  head[0] = BINARY_FORMAT_JSON;
  head.writeUInt32BE(prefix.length + p.tail.length, 1);
  prefix.copy(head, 5);
  return {
    binary: true,
    parts: [head, p.tail, ...p.atts],
    size: head.length + p.tail.length + p.attSize,
  };
}

/**
 * Packs a control message (never binary).
 * @param {unknown[]} msg
 * @returns {Packet}
 */
export function packControl(msg) {
  const b = Buffer.from(JSON.stringify(msg));
  return { binary: false, parts: [b], size: b.length };
}
