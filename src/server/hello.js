// Parsing of HELLO (PROTOCOL.md §4.1), shared by both transports.

import { ID_RE } from '../shared/constants.js';
import { ProtocolError } from '../shared/errors.js';

/**
 * @typedef {object} Hello parsed HELLO fields
 * @property {string} ns
 * @property {unknown} auth
 * @property {string | null} sid
 * @property {string | null} token
 * @property {boolean} create
 * @property {number} ack
 * @property {number} wait HTTP only: ms the response may be held
 * @property {boolean} fragments WebSocket only: the client understands fragments
 */

/**
 * @param {Record<string, unknown>} h
 * @returns {Hello}
 */
export function parseHello(h) {
  const ns = h.ns === undefined ? '/' : h.ns;
  if (typeof ns !== 'string' || !ns.startsWith('/')) throw new ProtocolError('bad ns');
  const ack = h.ack === undefined ? 0 : h.ack;
  if (!Number.isInteger(ack) || ack < 0) throw new ProtocolError('bad ack');
  let sid = null;
  let token = null;
  if (h.sid !== undefined || h.token !== undefined) {
    if (typeof h.sid !== 'string' || !ID_RE.test(h.sid)) throw new ProtocolError('bad sid');
    if (typeof h.token !== 'string' || !ID_RE.test(h.token)) throw new ProtocolError('bad token');
    sid = h.sid;
    token = h.token;
  }
  const wait = typeof h.wait === 'number' && Number.isFinite(h.wait) && h.wait > 0 ? h.wait : 0;
  return {
    ns, auth: h.auth, sid, token, create: h.create === true && sid !== null, ack, wait,
    fragments: h.fragments === true,
  };
}

