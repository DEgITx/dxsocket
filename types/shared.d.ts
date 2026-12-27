// Types shared by the server (`dxsocket`) and the client (`dxsocket/client`).

/** Minimal event emitter (copy-on-write listener lists). */
export class Emitter {
  on(event: string, fn: (...args: any[]) => void): this;
  addListener(event: string, fn: (...args: any[]) => void): this;
  once(event: string, fn: (...args: any[]) => void): this;
  /** Without arguments removes every listener; with only `event`, every listener of it. */
  off(event?: string, fn?: (...args: any[]) => void): this;
  removeListener(event: string, fn: (...args: any[]) => void): this;
  removeAllListeners(event?: string): this;
  listeners(event: string): Function[];
  hasListeners(event: string): boolean;
  listenerCount(event: string): number;
}

/** FAIL codes (PROTOCOL.md §4). */
export type FailCode = 'NO_HANDLER' | 'APP' | 'INTERNAL' | (string & {});

/**
 * Error answered by the peer with a FAIL message — or, thrown inside a request handler, the error
 * sent to the peer as `FAIL APP` with its message and data.
 */
export class RemoteError extends Error {
  constructor(message: string, data?: unknown, code?: FailCode);
  name: 'RemoteError';
  /** `APP` for application errors, `NO_HANDLER` when nothing handles the request, `INTERNAL`. */
  code: FailCode;
  /** Arbitrary JSON sent along with the error. */
  data?: unknown;
}

/** A request did not get an answer within its `timeout()`. */
export class TimeoutError extends Error {
  constructor(message?: string);
  name: 'TimeoutError';
}

/** The session the request belonged to ended before the answer arrived. */
export class SessionLostError extends Error {
  constructor(message?: string);
  name: 'SessionLostError';
}

/** The peer violated the protocol. */
export class ProtocolError extends Error {
  constructor(message: string);
  name: 'ProtocolError';
}

/** Why a session could not be resumed (`WELCOME.reason`, PROTOCOL.md §5). */
export type LostReason = 'unknown' | 'expired' | 'overflow' | 'mismatch' | 'rejected';

/** The transport a session is currently reachable through. */
export type TransportName = 'websocket' | 'http';

/**
 * Values that can be sent: anything JSON-serializable, plus binary (`ArrayBuffer`, typed arrays,
 * `Buffer`) anywhere in the arguments. Binary arrives as `Buffer` on the server and `Uint8Array`
 * on the client.
 */
export type Payload = unknown;
