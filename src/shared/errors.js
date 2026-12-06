import { FailCode } from './constants.js';

/**
 * Error answered by the peer with a FAIL message — or, when thrown inside a request handler,
 * the error that is sent to the peer as `FAIL APP` with its message and data.
 */
export class RemoteError extends Error {
  /**
   * @param {string} message
   * @param {unknown} [data] arbitrary JSON sent along with the error
   * @param {string} [code] FAIL code, `APP` by default
   */
  constructor(message, data, code = FailCode.APP) {
    super(message);
    this.name = 'RemoteError';
    this.code = code;
    if (data !== undefined) this.data = data;
  }
}

/** A request did not get an answer within its timeout. */
export class TimeoutError extends Error {
  constructor(message = 'operation has timed out') {
    super(message);
    this.name = 'TimeoutError';
  }
}

/** The session the request belonged to ended before the answer arrived. */
export class SessionLostError extends Error {
  constructor(message = 'session lost') {
    super(message);
    this.name = 'SessionLostError';
  }
}

/** The peer violated the protocol. */
export class ProtocolError extends Error {
  constructor(message) {
    super(message);
    this.name = 'ProtocolError';
  }
}
