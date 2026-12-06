// RFC 6455 opening handshake on top of node:http's `upgrade` event.

import { createHash } from 'node:crypto';
import { STATUS_CODES } from 'node:http';

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const KEY_RE = /^[+/0-9A-Za-z]{22}==$/;

/**
 * Validates an upgrade request.
 * @param {import('node:http').IncomingMessage} req
 * @param {string} subprotocol the subprotocol that must be offered
 * @returns {string | null} the Sec-WebSocket-Key, or null when the request is invalid
 */
export function checkUpgrade(req, subprotocol) {
  if (req.method !== 'GET') return null;
  if ((req.headers.upgrade ?? '').toLowerCase() !== 'websocket') return null;
  if (req.headers['sec-websocket-version'] !== '13') return null;
  const key = req.headers['sec-websocket-key'];
  if (typeof key !== 'string' || !KEY_RE.test(key.trim())) return null;
  const offered = (req.headers['sec-websocket-protocol'] ?? '')
    .split(',')
    .map((s) => s.trim());
  if (!offered.includes(subprotocol)) return null;
  return key.trim();
}

/**
 * Writes the 101 response.
 * @param {import('node:stream').Duplex} socket
 * @param {string} key
 * @param {string} subprotocol
 */
export function acceptUpgrade(socket, key, subprotocol) {
  const accept = createHash('sha1').update(key + GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
      'Upgrade: websocket\r\n' +
      'Connection: Upgrade\r\n' +
      `Sec-WebSocket-Accept: ${accept}\r\n` +
      `Sec-WebSocket-Protocol: ${subprotocol}\r\n` +
      '\r\n',
  );
}

/**
 * Rejects an upgrade with a plain HTTP response and closes the socket.
 * @param {import('node:stream').Duplex} socket
 * @param {number} status
 * @param {string} [message]
 */
export function rejectUpgrade(socket, status, message = STATUS_CODES[status] ?? '') {
  if (!socket.writable) {
    socket.destroy();
    return;
  }
  socket.end(
    `HTTP/1.1 ${status} ${STATUS_CODES[status] ?? ''}\r\n` +
      'Connection: close\r\n' +
      'Content-Type: text/plain; charset=utf-8\r\n' +
      `Content-Length: ${Buffer.byteLength(message)}\r\n` +
      '\r\n' +
      message,
    () => socket.destroy(),
  );
}
