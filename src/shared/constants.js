// Wire-level constants. See PROTOCOL.md.

export const PROTOCOL_VERSION = 1;
export const SUBPROTOCOL = 'dxsocket.1';

/** Message types (PROTOCOL.md §4). */
export const T = Object.freeze({
  HELLO: 0,
  WELCOME: 1,
  EVENT: 2,
  REQUEST: 3,
  REPLY: 4,
  VOLATILE: 5,
  ACK: 6,
  PING: 7,
  PONG: 8,
  CLOSE: 9,
  ERROR: 10,
  FAIL: 11,
});

/** CLOSE message codes (PROTOCOL.md §4.9) — terminate the session. */
export const CloseCode = Object.freeze({
  NORMAL: 0,
  SHUTDOWN: 1,
  PROTOCOL: 2,
  POLICY: 3,
});

/** WebSocket close codes (PROTOCOL.md §4.10). */
export const WsCode = Object.freeze({
  NORMAL: 1000,
  GOING_AWAY: 1001,
  PROTOCOL_ERROR: 1002,
  UNSUPPORTED: 1003,
  NO_STATUS: 1005,
  ABNORMAL: 1006,
  INVALID_DATA: 1007,
  POLICY: 1008,
  TOO_BIG: 1009,
  INTERNAL: 1011,
  HEARTBEAT: 4000,
  REPLACED: 4001,
  SEQ_GAP: 4002,
  REFUSED: 4403,
});

/** FAIL codes (PROTOCOL.md §4.5). */
export const FailCode = Object.freeze({
  NO_HANDLER: 'NO_HANDLER',
  APP: 'APP',
  INTERNAL: 'INTERNAL',
});

/** Reasons in WELCOME when a resume was not possible (PROTOCOL.md §4.2). */
export const LostReason = Object.freeze({
  UNKNOWN: 'unknown',
  EXPIRED: 'expired',
  OVERFLOW: 'overflow',
  MISMATCH: 'mismatch',
  REJECTED: 'rejected',
});

/** Format byte of the binary message form (PROTOCOL.md §3.1). */
export const BINARY_FORMAT_JSON = 0x01;

/** Format bytes of fragments of a large message, server → client (PROTOCOL.md §3.2). */
export const FRAGMENT_MORE = 0x02;
export const FRAGMENT_LAST = 0x03;

/** Data bytes per fragment; larger messages are split when the client supports it. */
export const FRAGMENT_SIZE = 16 * 1024;

/**
 * How often the receiver of a large message shows that it is still arriving, ms (PROTOCOL.md §7).
 * @param {number} pingInterval
 * @param {number} pingTimeout
 */
export const progressInterval = (pingInterval, pingTimeout) =>
  Math.min(1000, (pingInterval + pingTimeout) / 4);

/** Placeholder key for binary attachments. */
export const BIN_KEY = '$bin';

/** Largest valid seq / ack. */
export const MAX_SEQ = Number.MAX_SAFE_INTEGER;

/**
 * HTTP request bodies may exceed maxPayload by this much: room for HELLO and the batch framing
 * (PROTOCOL.md §3.3 "Body size").
 */
export const HTTP_BODY_OVERHEAD = 65536;

/** Format of sid and token (PROTOCOL.md §5.3). */
export const ID_RE = /^[A-Za-z0-9_-]{22,64}$/;

/**
 * Event names that belong to the library lifecycle and can neither be emitted to nor
 * received from the peer.
 */
export const RESERVED_EVENTS = new Set([
  'connect',
  'connect_error',
  'disconnect',
  'disconnecting',
  'newListener',
  'removeListener',
  'suspend',
  'resume',
]);
