// dxsocket client (browsers and Node ≥ 22). API modelled on socket.io-client v4.

import type { Emitter, TransportName } from './shared.js';

export { RemoteError, TimeoutError, SessionLostError, FailCode, LostReason, TransportName, Payload } from './shared.js';

export interface ClientOptions {
  /** Server endpoint path, default `/dxsocket`. */
  path?: string;
  /**
   * Sent with every connection attempt (`HELLO.auth`) and checked by the server middlewares when
   * a session is created, also with every HTTP request. A function is called each time (fresh
   * tokens).
   */
  auth?: unknown | (() => unknown | Promise<unknown>) | ((cb: (auth: unknown) => void) => void);
  /** Extra query parameters of the endpoint URL. */
  query?: Record<string, string>;
  /** Connect immediately, default true. */
  autoConnect?: boolean;
  /** default true */
  reconnection?: boolean;
  /** default Infinity */
  reconnectionAttempts?: number;
  /** Base backoff delay, ms, default 1000. */
  reconnectionDelay?: number;
  /** ms, default 5000. */
  reconnectionDelayMax?: number;
  /** Backoff jitter 0..1, default 0.5. */
  randomizationFactor?: number;
  /** ms to get WELCOME on a new WebSocket, default 20000. */
  timeout?: number;
  /** ms to wait for any message after a liveness probe, default 3000. */
  probeTimeout?: number;
  /** Max ms before acknowledging received messages, default 200. */
  ackDelay?: number;
  /** Acknowledge at once after this many messages, default 64. */
  ackThreshold?: number;
  /** Outbound buffer limit (unacknowledged or unsent messages), default 10000. */
  maxBufferedMessages?: number;
  /** Outbound buffer limit in bytes, default 64 MiB. */
  maxBufferedBytes?: number;
  /**
   * After a session loss, resend messages that were sent but not acknowledged (at-least-once,
   * may duplicate). Default false: they are dropped and reported to `onDrop`.
   */
  resendUnacked?: boolean;
  /** Events dropped after a session loss (dropped requests reject with `SessionLostError`). */
  onDrop?: (lost: { event: string; args: unknown[] }[]) => void;
  /** Use HTTP while the WebSocket is not open and as a long-poll fallback, default true. */
  http?: boolean;
  /** ms the server may hold an HTTP request carrying requests, to answer them in it, default 10000. */
  httpWait?: number;
  /** Failed WebSocket attempts in a row before long polling (the WebSocket keeps being retried), default 3. */
  pollAfter?: number;
  /**
   * ms without an open WebSocket before long polling, even if no attempt has failed yet (some
   * networks swallow the handshake), default 5000; `Infinity` turns this off.
   */
  pollTimeout?: number;
  /** Files uploaded at the same time, the others wait, default 3. */
  maxUploads?: number;
  /** Send cookies with cross-origin HTTP requests, default false. */
  withCredentials?: boolean;
  /** React to page visibility/online/pageshow/pagehide events (browsers), default true. */
  lifecycle?: boolean;
  /** WebSocket implementation, default `globalThis.WebSocket`. */
  WebSocket?: new (url: string, protocols?: string | string[]) => WebSocket;
}

export interface UploadParams {
  /** JSON for the application, comes to the handler along with the file. */
  meta?: unknown;
  /** `id` of an upload started earlier, to continue it (e.g. after a reload of the page). */
  id?: string;
  /** Bytes the server has. */
  onProgress?: (loaded: number, total: number) => void;
  /** Cancels the upload; the server deletes what it has. */
  signal?: AbortSignal;
}

/** Resolves with the result of the handler. */
export type Upload<T = any> = Promise<T> & {
  /** Keep it to continue the upload later. It is a secret: who knows it can continue the upload too. */
  readonly id: string;
};

/**
 * A client socket: one session with one namespace. Emits are reliable (exactly once, in order)
 * across reconnects within the session, and buffered while disconnected.
 */
export class Socket extends Emitter {
  /**
   * Public id of the session, the same as `socket.id` on the server; set after the first WELCOME,
   * changes only when a session is lost.
   */
  id: string | undefined;
  /** Whether the client is connected (WebSocket open, or long polling works). */
  connected: boolean;
  readonly disconnected: boolean;
  /** Whether the last `connect` restored the previous session (nothing was lost). */
  recovered: boolean;
  /**
   * Why the previous session was lost, set with a `connect` that has `recovered === false`
   * after a loss: a `LostReason` or the reason of the server's CLOSE (e.g. `server shutting
   * down`). `undefined` on the first connect, after a recovery and after `disconnect()`.
   */
  lostReason: string | undefined;
  readonly nsp: string;
  /** Connected or trying to (re)connect. */
  readonly active: boolean;
  readonly transport: TransportName | null;
  /** Messages waiting for acknowledgement (or for a connection). */
  readonly bufferedCount: number;

  /** Connected; check `recovered` (and `lostReason`) to know whether server state survived. */
  on(event: 'connect', fn: () => void): this;
  /**
   * Connection refused by the server (middleware: `err.message`, `err.data`; `err.retryAfter` if it is
   * temporary: the client tries again after that time plus the usual backoff) or attempt failed.
   * `socket.active` tells whether the client keeps trying: it is false in the handler of the last
   * error, when no `reconnectionAttempts` are left (then call `connect()` to start over). The same
   * goes for `disconnect`.
   */
  on(event: 'connect_error', fn: (err: Error & { data?: unknown; retryAfter?: number }) => void): this;
  /** The transport went away (`transport close`, `ping timeout`, `paused`, ...) or the session ended (`io server disconnect`, `io client disconnect`, `session lost`). */
  on(event: 'disconnect', fn: (reason: string) => void): this;
  /** Incoming event; the last argument is an ack callback when the server sent a request. */
  on(event: string, fn: (...args: any[]) => void): this;
  once(event: 'connect', fn: () => void): this;
  once(event: 'connect_error', fn: (err: Error & { data?: unknown; retryAfter?: number }) => void): this;
  once(event: 'disconnect', fn: (reason: string) => void): this;
  once(event: string, fn: (...args: any[]) => void): this;

  /** Starts connecting (no-op when active). Buffered emits go out over HTTP until the WebSocket is up. */
  connect(): this;
  open(): this;
  /** Ends the session: the server is told, buffered messages are discarded, pending requests fail. */
  disconnect(): this;
  close(): this;
  /**
   * Checks the connection now (PING, reconnect at once unless something arrives within
   * `probeTimeout`). Called automatically on page events; native wrappers call it when the app
   * returns to the foreground or the network changes. After a temporary refusal it does not try
   * again before `retryAfter` has passed.
   */
  probe(): void;
  /**
   * Gives up the connection and keeps the session, to save the battery while nobody looks at the
   * application (a phone app in the background). `disconnect` comes with the reason `paused`. Work in
   * progress is finished first, and what is sent during the pause is delivered too. Events of the
   * server wait for `resume()`, at most `sessionTimeout`: after that the session is lost.
   */
  pause(): void;
  /** Ends `pause()`: connects at once and receives what has been waiting. */
  resume(): void;

  /**
   * Sends an event. With a trailing function it becomes a request; the function gets the reply
   * arguments (with `timeout()`: `(err, ...args)`; without a timeout it is not called if the
   * request fails). Throws `RangeError` if the message exceeds `maxPayload` or the buffer is full.
   */
  emit(event: string, ...args: any[]): this;
  /** `emit('message', ...args)`. */
  send(...args: any[]): this;
  /**
   * Sends a request; resolves with the first reply argument. Rejects with `RemoteError`,
   * `TimeoutError` (see `timeout()`), `SessionLostError` or `RangeError`.
   */
  request<T = any>(event: string, ...args: any[]): Promise<T>;
  /**
   * Sends a file of any size to `io.handleUpload(name, ...)`: in parts over HTTP, next to the messages. It goes on
   * by itself after a lost connection or session and after a restart of the server. Rejects with
   * `RemoteError` (refused or failed), `SessionLostError` (`disconnect()`) or the reason of `signal`.
   */
  upload<T = any>(name: string, data: Blob | ArrayBuffer | ArrayBufferView | string, params?: UploadParams): Upload<T>;
  /** Alias of `request()`. */
  emitWithAck<T = any>(event: string, ...args: any[]): Promise<T>;
  /** Timeout of the next request. */
  timeout(ms: number): this;
  /** The next emit is dropped unless it can go over the open WebSocket right now. */
  readonly volatile: this;
  compress(compress?: boolean): this;

  /**
   * Handler for requests from the server; the (resolved) return value is the reply. Also called,
   * without a reply, for events that have no `on()` listener (a `RemoteError` is ignored then).
   */
  handle(name: string, fn: (...args: any[]) => unknown): this;
  unhandle(name: string): this;
  /**
   * Listener for every incoming event (and request that has an `on()` listener, with its ack
   * function last). Observes only: it does not answer requests.
   */
  onAny(fn: (event: string, ...args: any[]) => void): this;
  prependAny(fn: (event: string, ...args: any[]) => void): this;
  offAny(fn?: (event: string, ...args: any[]) => void): this;
  listenersAny(): ((event: string, ...args: any[]) => void)[];
}

/**
 * Creates a socket.
 *
 *     io()                                   same origin, namespace "/"
 *     io('/admin')                           same origin, namespace "/admin"
 *     io('https://example.com/admin', opts)  namespace "/admin" on example.com
 *
 * The endpoint path is `opts.path` (default `/dxsocket`), not the URL path.
 */
export function io(opts?: ClientOptions): Socket;
export function io(uri: string, opts?: ClientOptions): Socket;
export default io;
