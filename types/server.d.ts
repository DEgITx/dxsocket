// dxsocket server. API modelled on socket.io v4; see README.md for the differences.

import type { IncomingMessage, IncomingHttpHeaders, Server as HttpServer } from 'node:http';
import type { Server as HttpsServer } from 'node:https';
import type { Emitter, TransportName } from './shared.js';

export {
  RemoteError, TimeoutError, SessionLostError, ProtocolError,
  FailCode, LostReason, TransportName, Payload,
} from './shared.js';

/** WebSocket subprotocol of this protocol version: `dxsocket.1`. */
export const SUBPROTOCOL: string;
export const PROTOCOL_VERSION: number;

export interface CorsOptions {
  /** Allowed origins; `true` allows any. */
  origin: string | string[] | boolean | ((origin: string) => boolean);
  /** Send `Access-Control-Allow-Credentials` (cookies with cross-origin HTTP requests). */
  credentials?: boolean;
}

export interface ServerOptions {
  /** Endpoint path, default `/dxsocket`. */
  path?: string;
  /** ms between server PINGs, default 25000. */
  pingInterval?: number;
  /** Extra ms of silence before a transport is considered dead, default 20000. */
  pingTimeout?: number;
  /** ms a session survives without any transport, default 120000. */
  sessionTimeout?: number;
  /** ms to wait for HELLO on a new transport, default 10000. */
  connectTimeout?: number;
  /**
   * ms the middlewares of a new session may take together, default 15000. Then the client is refused
   * with a temporary error and tries again, and `onError` is called. `Infinity` turns this off.
   */
  middlewareTimeout?: number;
  /** Max size of one message in bytes, default 1 MiB. */
  maxPayload?: number;
  /**
   * Per-session limit of unacknowledged outbound messages, default 10000. Exceeding it ends the
   * session (`buffer overflow`); the client is told explicitly.
   */
  maxBufferedMessages?: number;
  /** Per-session limit of unacknowledged outbound bytes, default max(16 MiB, 4 × maxPayload). */
  maxBufferedBytes?: number;
  /** Max ms before acknowledging received messages, default 200. */
  ackDelay?: number;
  /** Acknowledge at once after this many messages, default 64. */
  ackThreshold?: number;
  /** Accept or refuse a transport before the handshake (e.g. an Origin check). */
  allowRequest?: ((req: IncomingMessage) => boolean | Promise<boolean>) | null;
  /** Destroy upgrade requests for other paths that nobody answered, default true. */
  destroyUpgrade?: boolean;
  /** ms, default 1000. */
  destroyUpgradeTimeout?: number;
  /** Max ms an HTTP request may be held (long poll), default min(30000, pingInterval). */
  httpWaitMax?: number;
  /** CORS for the HTTP transport (cross-origin clients), default off. */
  cors?: CorsOptions | false;
  /** Errors thrown by application handlers and listeners; default `console.error`. */
  onError?: ((err: unknown, socket: Socket | null, context: string) => void) | null;
}

/**
 * Connection middleware: runs once per session, before `connection` (not on resume). Calling
 * `next(err)`, throwing or rejecting refuses the client: it gets `connect_error` with
 * `err.message` and `err.data`, and does not reconnect — unless `err.retryAfter` (ms, ≥ 0) says that
 * the refusal is temporary (e.g. a database is down): then it keeps trying by itself.
 */
export type Middleware = (socket: Socket, next: (err?: Error & { data?: unknown; retryAfter?: number }) => void) => void | Promise<void>;

/**
 * Shared request handler: `(socket, ...args)`; the (resolved) return value is the reply. Also called,
 * without a reply, for events that have no `on()` listener (a `RemoteError` is ignored then).
 */
export type SharedHandler = (socket: Socket, ...args: any[]) => unknown;
/** Per-socket request handler: `(...args)`; the (resolved) return value is the reply. */
export type Handler = (...args: any[]) => unknown;

export interface UploadInfo {
  /** A secret of the client: do not show it to others. */
  id: string;
  /** Bytes. */
  size: number;
  /** What the client sent along. Not checked by anybody yet. */
  meta: any;
}

export interface UploadOptions {
  /**
   * Directory of unfinished uploads, created if needed. Only for this: unfinished files and answers in it are deleted
   * after `expires`. If it is on the disk where the files go in the end, moving them is instant.
   */
  dir: string;
  /** Bytes, default 100 MiB. */
  maxSize?: number;
  /** ms, how long unfinished uploads and answers are kept, default 48 hours. */
  expires?: number;
  /** Called once, before the first byte: throw a `RemoteError` to refuse. */
  check?: (socket: Socket, upload: UploadInfo) => unknown;
  /** Whose upload it is (e.g. the user id): only the same owner can continue it. */
  owner?: (socket: Socket) => string | number | null | undefined;
}

/**
 * Gets the complete file: moves or reads it, afterwards it is deleted. The (resolved) return value, JSON, is what
 * `upload()` on the client resolves with; a thrown `RemoteError` rejects it. Called once per upload, except when the
 * server goes down while it is running: then once more after the restart.
 */
export type UploadHandler = (socket: Socket, file: UploadInfo & { path: string }) => unknown;

export class Server {
  /**
   * `new Server()` — attach later with `attach()` or `listen()`;
   * `new Server(httpServer, opts)`; `new Server(port, opts)`; `new Server(opts)`.
   */
  constructor(srv?: HttpServer | HttpsServer | number | ServerOptions, opts?: ServerOptions);
  readonly opts: Required<ServerOptions>;
  httpServer: HttpServer | HttpsServer | null;
  /** The default namespace `/`. */
  readonly sockets: Namespace;

  /**
   * Attaches to an HTTP(S) server: handles WebSocket upgrades and HTTP requests on `path`; other
   * requests still reach the listeners registered before (e.g. an Express app).
   */
  attach(srv: HttpServer | HttpsServer): this;
  /** Creates an HTTP server listening on `port` and attaches to it. */
  listen(port: number): this;
  /** Returns (creating if needed) a namespace. */
  of(name: string): Namespace;
  /**
   * Ends every session (clients get CLOSE "server shutting down" and later start new sessions),
   * stops timers and closes the HTTP server.
   */
  close(cb?: (err?: Error) => void): void;

  // shortcuts to the default namespace
  on(event: 'connection' | 'connect', fn: (socket: Socket) => void): this;
  on(event: string, fn: (...args: any[]) => void): this;
  once(event: 'connection' | 'connect', fn: (socket: Socket) => void): this;
  once(event: string, fn: (...args: any[]) => void): this;
  off(event?: string, fn?: (...args: any[]) => void): this;
  use(fn: Middleware): this;
  handle(name: string, fn: SharedHandler): this;
  unhandle(name: string): this;
  handleUpload(name: string, opts: UploadOptions, fn: UploadHandler): this;
  emit(event: string, ...args: any[]): boolean;
  send(...args: any[]): boolean;
  to(rooms: string | string[]): BroadcastOperator;
  in(rooms: string | string[]): BroadcastOperator;
  except(rooms: string | string[]): BroadcastOperator;
  readonly volatile: BroadcastOperator;
  readonly local: BroadcastOperator;
  fetchSockets(): Promise<Socket[]>;
  socketsJoin(rooms: string | string[]): void;
  socketsLeave(rooms: string | string[]): void;
  disconnectSockets(): void;
}

export class Namespace extends Emitter {
  readonly name: string;
  readonly server: Server;
  /** Sockets of live sessions (connected or temporarily detached), by id. */
  readonly sockets: Map<string, Socket>;
  /** Room name → ids of its sockets (a copy, for introspection). */
  readonly rooms: Map<string, Set<string>>;

  on(event: 'connection' | 'connect', fn: (socket: Socket) => void): this;
  on(event: string, fn: (...args: any[]) => void): this;
  once(event: 'connection' | 'connect', fn: (socket: Socket) => void): this;
  once(event: string, fn: (...args: any[]) => void): this;

  use(fn: Middleware): this;
  /**
   * Registers a request handler shared by all sockets of the namespace (registered once, not per
   * connection). A thrown `RemoteError` is sent as `FAIL APP`, any other error as
   * `FAIL INTERNAL` (and reported to `onError`).
   */
  handle(name: string, fn: SharedHandler): this;
  unhandle(name: string): this;
  /** Receives files sent with `socket.upload(name, file)`. They go straight to the disk. */
  handleUpload(name: string, opts: UploadOptions, fn: UploadHandler): this;

  /** Sends an event to every socket of the namespace (reliable; buffered for detached sessions). */
  emit(event: string, ...args: any[]): boolean;
  /** `emit('message', ...args)`. */
  send(...args: any[]): boolean;
  to(rooms: string | string[]): BroadcastOperator;
  in(rooms: string | string[]): BroadcastOperator;
  except(rooms: string | string[]): BroadcastOperator;
  readonly volatile: BroadcastOperator;
  readonly local: BroadcastOperator;
  compress(compress?: boolean): BroadcastOperator;
  fetchSockets(): Promise<Socket[]>;
  socketsJoin(rooms: string | string[]): void;
  socketsLeave(rooms: string | string[]): void;
  disconnectSockets(): void;
}

/** Targets of a broadcast. Chained `to()`/`in()` are a union; `except()` excludes. */
export class BroadcastOperator {
  to(rooms: string | string[]): BroadcastOperator;
  in(rooms: string | string[]): BroadcastOperator;
  except(rooms: string | string[]): BroadcastOperator;
  /** Only to clients reachable right now; nothing is buffered. */
  readonly volatile: BroadcastOperator;
  /** Accepted for socket.io compatibility (single process). */
  readonly local: BroadcastOperator;
  compress(compress?: boolean): BroadcastOperator;
  /** Serialized once for all recipients. Acknowledgement callbacks are not supported. */
  emit(event: string, ...args: any[]): boolean;
  fetchSockets(): Promise<Socket[]>;
  socketsJoin(rooms: string | string[]): void;
  socketsLeave(rooms: string | string[]): void;
  disconnectSockets(): void;
}

/** What the client sent when the session was created; fixed for the session's lifetime. */
export interface Handshake {
  headers: IncomingHttpHeaders;
  /** Remote address of the connection that created the session. */
  address: string;
  query: Record<string, string>;
  /** `auth` option of the client (`HELLO.auth`). */
  auth: any;
  time: string;
  issued: number;
  url: string;
  secure: boolean;
}

/** The transport currently (or last) attached to the session. */
export interface ConnInfo {
  transport: TransportName;
  address: string;
  headers: IncomingHttpHeaders;
}

/**
 * The application's view of one session. It survives transport loss: rooms, `data` and listeners
 * stay while the client reconnects; `disconnect` fires only when the session ends.
 */
export class Socket extends Emitter {
  /** Public id of the session, generated by the server; stable across reconnects. */
  readonly id: string;
  readonly nsp: Namespace;
  readonly server: Server;
  readonly handshake: Handshake;
  readonly conn: ConnInfo;
  /** Application data that lives as long as the session. */
  data: any;
  /** Rooms of the socket, including its own id. */
  readonly rooms: Set<string>;
  /** Always false: a resumed session does not fire `connection` again. socket.io compatibility. */
  readonly recovered: false;
  /** Whether the client is reachable right now (WebSocket attached, or HTTP used recently). */
  readonly connected: boolean;
  /** Whether the session has ended. */
  readonly disconnected: boolean;
  readonly transport: TransportName | null;

  /** Fired when the session ends (`client namespace disconnect`, `server namespace disconnect`, `session timeout`, `buffer overflow`, `server shutting down`, ...). */
  on(event: 'disconnect' | 'disconnecting', fn: (reason: string) => void): this;
  /** The client stopped being reachable; the session waits for it (up to `sessionTimeout`). */
  on(event: 'suspend', fn: (reason: string) => void): this;
  /** The client is reachable again; everything buffered meanwhile is being delivered. */
  on(event: 'resume', fn: () => void): this;
  /** Incoming event; the last argument is an ack callback when the client sent a request. */
  on(event: string, fn: (...args: any[]) => void): this;
  once(event: 'disconnect' | 'disconnecting' | 'suspend', fn: (reason: string) => void): this;
  once(event: string, fn: (...args: any[]) => void): this;

  /**
   * Sends an event (reliable: buffered while the client is away). With a trailing function the
   * event becomes a request; the function gets the reply arguments (with `timeout()`:
   * `(err, ...args)`; without a timeout it is not called if the request fails).
   */
  emit(event: string, ...args: any[]): boolean;
  /**
   * Sends a request; resolves with the first reply argument. Rejects with `RemoteError`,
   * `TimeoutError` (see `timeout()`) or `SessionLostError`.
   */
  request<T = any>(event: string, ...args: any[]): Promise<T>;
  /** Alias of `request()`. */
  emitWithAck<T = any>(event: string, ...args: any[]): Promise<T>;
  /** Timeout of the next request. */
  timeout(ms: number): this;
  /** The next emit is dropped unless the client is reachable over the WebSocket right now. */
  readonly volatile: this;
  compress(compress?: boolean): this;

  /**
   * Request handler for this socket only; takes precedence over `io.handle()` and `on()`
   * listeners.
   */
  handle(name: string, fn: Handler): this;
  unhandle(name: string): this;
  /**
   * Listener for every incoming event (and request that has an `on()` listener, with its ack
   * function last). Observes only: it does not answer requests.
   */
  onAny(fn: (event: string, ...args: any[]) => void): this;
  prependAny(fn: (event: string, ...args: any[]) => void): this;
  offAny(fn?: (event: string, ...args: any[]) => void): this;
  listenersAny(): ((event: string, ...args: any[]) => void)[];

  join(rooms: string | string[]): this;
  leave(room: string): this;
  /** Broadcast to rooms, excluding this socket. */
  to(rooms: string | string[]): BroadcastOperator;
  in(rooms: string | string[]): BroadcastOperator;
  except(rooms: string | string[]): BroadcastOperator;
  /** Broadcast to every socket of the namespace except this one. */
  readonly broadcast: BroadcastOperator;

  /** Ends the session; the client gets `disconnect` ("io server disconnect") and does not reconnect. */
  disconnect(close?: boolean): this;
}
