// dxsocket client (browser and Node ≥ 22). Web-standard APIs only.
// Implements PROTOCOL.md §5.2, §6, §7, §8 over WebSocket and the HTTP transport (§3.3, §8.4).

import { Emitter } from '../shared/emitter.js';
import {
  byteLength, decode, decodeBatch, encodeBatch, encodeWithTail, joinBytes, joinFragments, prepareTail,
} from '../shared/codec.js';
import {
  CloseCode, FRAGMENT_LAST, FRAGMENT_MORE, FailCode, RESERVED_EVENTS, SUBPROTOCOL, T, WsCode, progressInterval,
} from '../shared/constants.js';
import { RemoteError, SessionLostError, TimeoutError } from '../shared/errors.js';
import { newId } from './id.js';
import { startUpload } from './upload.js';

const emitLocal = Emitter.prototype.emit;

/**
 * @typedef {object} ClientOptions
 * @property {string} [path] server endpoint path, default "/dxsocket"
 * @property {unknown | (() => unknown | Promise<unknown>) | ((cb: (auth: unknown) => void) => void)} [auth]
 *   sent in HELLO.auth on every connection attempt and with every HTTP request; a function is
 *   called each time
 * @property {Record<string, string>} [query] extra query parameters of the endpoint URL
 * @property {boolean} [autoConnect] connect immediately, default true
 * @property {boolean} [reconnection] default true
 * @property {number} [reconnectionAttempts] default Infinity
 * @property {number} [reconnectionDelay] base backoff delay, ms, default 1000
 * @property {number} [reconnectionDelayMax] ms, default 5000
 * @property {number} [randomizationFactor] backoff jitter 0..1, default 0.5
 * @property {number} [timeout] ms to get WELCOME on a new WebSocket, default 20000
 * @property {number} [probeTimeout] ms to wait for any message after a liveness probe, default 3000
 * @property {number} [ackDelay] max ms before acknowledging received messages, default 200
 * @property {number} [ackThreshold] acknowledge at once after this many messages, default 64
 * @property {number} [maxBufferedMessages] outbound buffer limit, default 10000
 * @property {number} [maxBufferedBytes] outbound buffer limit, default 64 MiB
 * @property {boolean} [resendUnacked] after a session loss, resend messages that were sent but
 *   not acknowledged (at-least-once; may duplicate). Default false: they are dropped.
 * @property {(lost: { event: string, args: unknown[] }[]) => void} [onDrop] called with the events
 *   dropped after a session loss (dropped requests reject with SessionLostError instead)
 * @property {boolean} [http] use the HTTP transport while the WebSocket is not open and as a
 *   long-poll fallback, default true (needs `fetch`)
 * @property {number} [httpWait] ms the server may hold an HTTP request that carries requests,
 *   so their replies come back in the same response, default 10000
 * @property {number} [pollAfter] consecutive failed WebSocket attempts before switching to long
 *   polling (the WebSocket keeps being retried), default 3
 * @property {number} [pollTimeout] ms without an open WebSocket before switching to long polling,
 *   even if no attempt has failed yet (some networks swallow the handshake), default 5000
 * @property {number} [maxUploads] files uploaded at the same time, the others wait, default 3
 * @property {boolean} [withCredentials] send cookies with cross-origin HTTP requests, default false
 * @property {boolean} [lifecycle] listen to page visibility/online/pageshow/pagehide events,
 *   default true (browsers only)
 * @property {typeof WebSocket} [WebSocket] WebSocket implementation, default globalThis.WebSocket
 */

const DEFAULTS = {
  path: '/dxsocket',
  auth: undefined,
  query: undefined,
  autoConnect: true,
  reconnection: true,
  reconnectionAttempts: Infinity,
  reconnectionDelay: 1000,
  reconnectionDelayMax: 5000,
  randomizationFactor: 0.5,
  timeout: 20000,
  probeTimeout: 3000,
  ackDelay: 200,
  ackThreshold: 64,
  maxBufferedMessages: 10000,
  maxBufferedBytes: 64 * 1024 * 1024,
  resendUnacked: false,
  onDrop: undefined,
  http: true,
  httpWait: 10000,
  pollAfter: 3,
  pollTimeout: 5000,
  maxUploads: 3,
  withCredentials: false,
  lifecycle: true,
  WebSocket: undefined,
};

/** maxPayload assumed for the HTTP transport before the server told us its own. */
const DEFAULT_HTTP_LIMIT = 1024 * 1024;
/** Concurrent HTTP requests carrying messages. */
const MAX_HTTP_IN_FLIGHT = 4;
/** Delay before resending messages an HTTP response did not acknowledge. */
const HTTP_RESEND_DELAY = 500;
/**
 * How long messages from an HTTP response wait for a request that acknowledges them. Less than the
 * second after which the server repeats them in the long poll it holds (PROTOCOL.md §3.3).
 */
const HTTP_ACK_DELAY = 300;
/**
 * An HTTP request failing at the network level faster than this most likely never reached the
 * server: its messages are not considered transmitted (PROTOCOL.md §8.3).
 */
const HTTP_FAST_FAIL = 1000;
/**
 * Upload speed allowed for in the timeout of an HTTP request, bytes per ms: `fetch` does not
 * report upload progress (PROTOCOL.md §3.3 "Timeouts").
 */
const HTTP_MIN_UPLOAD_RATE = 16;
/** Statuses with which the server rejects a batch before processing it. */
const REJECTED_STATUSES = new Set([400, 403, 405, 413, 503]);
/** Longest delay `setTimeout` supports. */
const MAX_DELAY = 2 ** 31 - 1;

/**
 * The error for `connect_error` from the content of ERROR (PROTOCOL.md §4.3).
 * @param {{ message?: unknown, data?: unknown, retryAfter?: unknown }} e
 * @returns {Error & { data?: unknown, retryAfter?: number }} with `retryAfter` if it is temporary
 */
function refusedError(e) {
  /** @type {Error & { data?: unknown, retryAfter?: number }} */
  const err = new Error(typeof e?.message === 'string' ? e.message : 'connection refused');
  if (e?.data !== undefined) err.data = e.data;
  const after = e?.retryAfter;
  if (typeof after === 'number' && after >= 0) err.retryAfter = Math.min(after, MAX_DELAY);
  return err;
}

/**
 * Reads a response body, reporting every piece that arrives.
 * @param {Response} res
 * @param {() => void} onProgress
 * @returns {Promise<Uint8Array>}
 */
async function readBytes(res, onProgress) {
  onProgress();
  const reader = res.body?.getReader?.();
  if (!reader) return new Uint8Array(await res.arrayBuffer());
  /** @type {Uint8Array[]} */
  const parts = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return joinBytes(parts, size);
    onProgress();
    parts.push(value);
    size += value.byteLength;
  }
}

/**
 * Lets the attachments of a binary tail point into its encoded message, so the bytes are kept
 * once, and later changes to the application's buffers do not affect what is sent.
 * @param {import('../shared/codec.js').Tail} tail
 * @param {Uint8Array} data `encodeWithTail(..., tail)`
 * @returns {import('../shared/codec.js').Tail}
 */
function rebaseAttachments(tail, data) {
  if (!tail.binary) return tail;
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  let off = 5 + view.getUint32(1);
  const atts = tail.atts.map(() => {
    const len = view.getUint32(off);
    const a = data.subarray(off + 4, off + 4 + len);
    off += 4 + len;
    return a;
  });
  return { binary: true, text: tail.text, atts };
}

/**
 * @typedef {object} OutEntry an outbound reliable message. Text messages keep only their tail
 *   (the full text is rebuilt for each send); binary ones keep their encoded bytes.
 * @property {number} seq
 * @property {number} type
 * @property {import('../shared/codec.js').Tail} tail
 * @property {Uint8Array | undefined} bin encoded binary message
 * @property {number} size
 * @property {boolean} sent transmitted at least once in the current session
 * @property {boolean} inFlight carried by an HTTP request that has not completed
 * @property {string} [event] kept only for `onDrop`
 * @property {unknown[]} [args] kept only for `onDrop`
 */

/**
 * @param {OutEntry} e
 * @returns {string | Uint8Array}
 */
function encodedEntry(e) {
  return e.bin ?? encodeWithTail(e.type, e.seq, e.tail);
}

/**
 * @typedef {object} Pending
 * @property {number} seq
 * @property {(err: Error | null, args?: unknown[]) => void} cb
 * @property {ReturnType<typeof setTimeout> | null} timer
 */

/**
 * @typedef {{ sid: string, token: string, id: string, resumed: boolean, reason?: string, ack: number,
 *   pingInterval: number, pingTimeout: number, sessionTimeout: number, maxPayload: number,
 *   more?: boolean }} Welcome
 */

export class Socket extends Emitter {
  /**
   * Public id of the session, the same as `socket.id` on the server; set after the first WELCOME.
   * @type {string | undefined}
   */
  id = undefined;
  /** Whether the client is connected (WebSocket open, or long polling works). */
  connected = false;
  /** Whether the last `connect` restored the previous session (state on the server preserved). */
  recovered = false;
  /**
   * Why the previous session was lost, set with a `connect` that has `recovered === false`
   * after a loss: `WELCOME.reason` (`expired`, `overflow`, `unknown`, `mismatch`,
   * `rejected`) or the reason of the server's CLOSE (e.g. `server shutting down`).
   * `undefined` on the first connect, after a recovery and after `disconnect()`.
   * @type {string | undefined}
   */
  lostReason = undefined;
  /** Namespace. */
  nsp;

  /** @type {Required<ClientOptions>} */
  #opts;
  #url;
  #httpUrl;
  #active = false;
  /** @type {'websocket' | 'http' | null} transport the `connected` state comes from */
  #via = null;

  /** @type {WebSocket | null} */
  #ws = null;
  #welcomed = false;

  // session
  /** @type {string | null} */
  #sid = null;
  /** @type {string | null} */
  #token = null;
  /** `WELCOME.id` of the current session. @type {string | undefined} */
  #publicId = undefined;
  #create = true;
  /** A WELCOME was received for the current sid. */
  #established = false;
  /** A `connect` was emitted in the current session (for `recovered`). */
  #connectedOnce = false;
  /** Reason of a session loss, until the next `connect` reports it in `lostReason`. */
  /** @type {string | undefined} */
  #lostPending = undefined;
  /** Incremented whenever the session is reset; stale HTTP responses are ignored. */
  #epoch = 0;
  #outSeq = 0;
  /** @type {OutEntry[]} */
  #out = [];
  #outHead = 0;
  #outBytes = 0;
  #inSeq = 0;
  #unacked = 0;
  /** @type {Map<number, Pending>} */
  #pending = new Map();

  // server parameters (from WELCOME)
  #pingInterval = 25000;
  #pingTimeout = 20000;
  #maxPayload = Infinity;

  // WebSocket timers
  #lastRecvAt = 0;
  /** Data of the fragments of an incomplete message. @type {Uint8Array[]} */
  #fragments = [];
  #fragmentsSize = 0;
  /** When we last showed the server that a large message is arriving. */
  #progressAt = 0;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #ackTimer = null;
  /** @type {ReturnType<typeof setInterval> | null} */
  #liveTimer = null;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #probeTimer = null;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #reconnectTimer = null;
  /** When it fires. */
  #reconnectAt = 0;
  /** `#reconnectTimer` waits for the `retryAfter` of a refusal. */
  #reconnectRefused = false;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #connectTimer = null;
  #attempts = 0;
  #wsFailures = 0;
  #frozen = false;
  /** `pause()` was called. */
  #paused = false;
  #restQueued = false;
  #listening = false;

  /** Number of WELCOMEs over a WebSocket, to notice one that came during an HTTP request. */
  #wsWelcomes = 0;
  /** Number of WELCOMEs over HTTP, and its value when the last HELLO was sent over a WebSocket. */
  #httpWelcomes = 0;
  #httpWelcomesAtHello = 0;

  // HTTP transport
  #httpInFlight = 0;
  /** Those of them that carry messages (not polls). */
  #httpBatches = 0;
  /** @type {Set<AbortController>} */
  #httpControllers = new Set();
  #flushQueued = false;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #httpRetryTimer = null;
  /** When it fires. */
  #httpRetryAt = 0;
  /** `#httpRetryTimer` waits for the `retryAfter` of a refusal. */
  #httpRefused = false;
  #httpFailures = 0;
  /** The highest ack sent in a HELLO over HTTP. */
  #httpAcked = 0;
  /** @type {ReturnType<typeof setTimeout> | null} */
  #httpAckTimer = null;
  /** The last response was truncated (`WELCOME.more`): the next poll fetches the rest. */
  #more = false;
  #pollMode = false;
  /** Switches to long polling when the WebSocket does not open in time. @type {ReturnType<typeof setTimeout> | null} */
  #pollTimer = null;
  /** The long poll in flight. @type {AbortController | null} */
  #poller = null;

  // uploads
  /** Aborted by `disconnect()`. */
  #uploadStop = new AbortController();
  /** Aborted when the connection is found dead. */
  #uploadNetwork = new AbortController();
  #uploadsActive = 0;
  /** Uploads waiting for their turn. @type {(() => void)[]} */
  #uploadQueue = [];
  /** Uploads waiting for a session or for the end of a backoff. @type {Set<() => void>} */
  #uploadWaiters = new Set();

  // API state
  /** @type {Function[]} */
  #any = [];
  /** @type {Map<string, Function>} */
  #handlers = new Map();
  #flagTimeout = 0;
  #flagVolatile = false;

  /**
   * @param {string} url WebSocket URL of the endpoint (ws:// or wss://, path included)
   * @param {string} nsp namespace
   * @param {ClientOptions} [opts]
   */
  constructor(url, nsp, opts = {}) {
    super();
    this.#opts = /** @type {Required<ClientOptions>} */ ({ ...DEFAULTS, ...opts });
    this.#url = url;
    const u = new URL(url);
    u.protocol = u.protocol === 'wss:' ? 'https:' : 'http:';
    u.searchParams.set('v', '1');
    this.#httpUrl = u.toString();
    this.nsp = nsp;
    if (this.#opts.autoConnect) this.connect();
  }

  /** Whether the socket is connected or trying to (re)connect. */
  get active() {
    return this.#active;
  }

  get disconnected() {
    return !this.connected;
  }

  /** @returns {'websocket' | 'http' | null} */
  get transport() {
    return this.#via;
  }

  // ---------------------------------------------------------------- connection

  /**
   * Starts connecting (no-op when already active). Messages emitted before are sent right away
   * over HTTP while the WebSocket is being established.
   * @returns {this}
   */
  connect() {
    if (this.#active) return this;
    this.#active = true;
    this.#paused = false;
    this.#attempts = 0;
    this.#wsFailures = 0;
    this.#listen(true);
    this.#ensureIds();
    this.#open();
    this.#kickHttp();
    return this;
  }

  /** socket.io alias of `connect`. */
  open() {
    return this.connect();
  }

  /**
   * Ends the session: the server is told (CLOSE), buffered messages are discarded, pending
   * requests fail with SessionLostError. A later `connect()` starts a new session.
   * @returns {this}
   */
  disconnect() {
    const wasConnected = this.connected;
    if (this.#ws && this.#welcomed) this.#rawSend([T.CLOSE, CloseCode.NORMAL, '']);
    else if (this.#sessionMayExist()) this.#sendCloseOverHttp(false);
    this.#active = false;
    this.#listen(false);
    this.#clearReconnect();
    this.#dropTransport(WsCode.NORMAL);
    this.#endSession();
    if (wasConnected) this.#lifecycle('disconnect', 'io client disconnect');
    return this;
  }

  /** socket.io alias of `disconnect`. */
  close() {
    return this.disconnect();
  }

  /**
   * Checks the connection now: if the WebSocket is open, sends PING and reconnects immediately
   * unless something arrives within `probeTimeout`; if it is down, reconnects immediately, but
   * not before the `retryAfter` of a refusal has passed.
   * Called automatically on page visibility/online/pageshow events; native wrappers can call it
   * when the app returns to the foreground or the network changes.
   */
  probe() {
    if (!this.#active || this.#frozen || this.#resting()) return;
    this.#wakeUploads();
    if (!this.#ws) {
      // The clock, not only the timers: they may stand still while the device sleeps.
      const now = Date.now();
      if (!this.#reconnectRefused || now >= this.#reconnectAt) this.#open();
      if (!this.#httpRefused || now >= this.#httpRetryAt) this.#retryHttpNow();
      return;
    }
    if (!this.#welcomed || this.#probeTimer) return;
    const since = Date.now();
    this.#rawSend([T.PING, this.#inSeq]);
    this.#unacked = 0;
    this.#probeTimer = setTimeout(() => {
      this.#probeTimer = null;
      if (this.#lastRecvAt < since) this.#transportLost('ping timeout', true);
    }, this.#opts.probeTimeout);
  }

  /**
   * For an application that nobody looks at (a phone app in the background): gives up the connection, which
   * costs battery even when nothing happens, and keeps the session. What the server sends meanwhile waits
   * for `resume()`, at most `sessionTimeout`; after that the session is lost.
   * Work in progress is finished first: the connection stays while messages are not delivered, requests are
   * not answered or files are being uploaded. Messages sent during the pause are delivered too.
   */
  pause() {
    if (!this.#active || this.#paused) return;
    this.#paused = true;
    this.#restSoon();
  }

  /** Ends `pause()`: connects at once and receives what has been waiting. */
  resume() {
    if (!this.#paused) return;
    this.#paused = false;
    this.#attempts = 0;
    this.probe();
  }

  /** Paused with nothing left to do: no transport is needed. */
  #resting() {
    return this.#paused && this.#outHead === this.#out.length && this.#pending.size === 0 &&
      this.#uploadsActive === 0;
  }

  /** Gives up the connection during a pause, once the code that has finished the last work has run. */
  #restSoon() {
    if (!this.#paused || this.#restQueued) return;
    this.#restQueued = true;
    queueMicrotask(() => {
      this.#restQueued = false;
      if (!this.#active || !this.#resting()) return;
      if (!this.#reconnectRefused) this.#clearReconnect(); // `retryAfter` still applies after the pause
      this.#stopPollTimer();
      this.#releasePoll();
      this.#flushAck(); // or the server would send it all again
      this.#dropTransport(WsCode.NORMAL);
      const wasConnected = this.connected;
      this.#via = null;
      this.connected = false;
      if (wasConnected) this.#lifecycle('disconnect', 'paused');
    });
  }

  /** During a pause HTTP is enough for the work that appears, unless it cannot be used. */
  #openDuringPause() {
    if (!this.#paused || !this.#active || this.#frozen || this.#ws || this.#reconnectTimer) return;
    if (!this.#opts.http || !this.#established) this.#open();
  }

  #ensureIds() {
    if (this.#sid) return;
    this.#sid = newId();
    this.#token = newId();
    this.#create = true;
  }

  #open() {
    this.#clearReconnect();
    this.#ensureIds();
    this.#startPollTimer();
    const WS = this.#opts.WebSocket ?? globalThis.WebSocket;
    /** @type {WebSocket} */
    let ws;
    try {
      if (!WS) throw new Error('no WebSocket implementation available');
      ws = new WS(this.#url, SUBPROTOCOL);
    } catch (err) {
      this.#onWsAttemptFailed();
      this.#scheduleReconnect(false);
      if (!this.connected) this.#lifecycle('connect_error', err);
      return;
    }
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;
    this.#welcomed = false;
    this.#connectTimer = setTimeout(() => {
      if (this.#ws === ws && !this.#welcomed) this.#transportLost('timeout', false);
    }, this.#opts.timeout);

    ws.onmessage = (e) => {
      if (this.#ws === ws) this.#onData(e.data);
    };
    ws.onclose = (e) => {
      if (this.#ws === ws) this.#transportLost(e.code === WsCode.REPLACED ? 'transport replaced' : 'transport close', false);
    };
    ws.onerror = () => {};
    ws.onopen = async () => {
      let auth;
      try {
        auth = await this.#resolveAuth();
      } catch (err) {
        if (this.#ws !== ws) return;
        this.#lifecycle('connect_error', err);
        this.#transportLost('auth error', false);
        return;
      }
      if (this.#ws !== ws || ws.readyState !== 1) return;
      const hello = this.#hello();
      hello.fragments = true;
      if (auth !== undefined) hello.auth = auth;
      this.#httpWelcomesAtHello = this.#httpWelcomes;
      ws.send(JSON.stringify([T.HELLO, hello]));
    };
  }

  /** @returns {Record<string, unknown>} */
  #hello() {
    /** @type {Record<string, unknown>} */
    const hello = { ns: this.nsp, sid: this.#sid, token: this.#token, ack: this.#inSeq };
    if (this.#create) hello.create = true;
    return hello;
  }

  #resolveAuth() {
    const auth = this.#opts.auth;
    if (typeof auth !== 'function') return Promise.resolve(auth);
    if (auth.length >= 1) return new Promise((resolve) => auth(resolve));
    return Promise.resolve(auth());
  }

  /**
   * Closes the current WebSocket without waiting for the closing handshake.
   * @param {number} code
   */
  #dropTransport(code) {
    const ws = this.#ws;
    if (!ws) return;
    this.#ws = null;
    this.#welcomed = false;
    this.#fragments = [];
    this.#fragmentsSize = 0;
    ws.onmessage = ws.onclose = ws.onopen = null;
    try {
      ws.close(code);
    } catch {
      // CONNECTING sockets may throw in some implementations
    }
    this.#stopTimers();
  }

  #stopTimers() {
    if (this.#connectTimer) clearTimeout(this.#connectTimer);
    if (this.#liveTimer) clearInterval(this.#liveTimer);
    if (this.#probeTimer) clearTimeout(this.#probeTimer);
    if (this.#ackTimer) clearTimeout(this.#ackTimer);
    this.#connectTimer = this.#liveTimer = this.#probeTimer = this.#ackTimer = null;
  }

  /**
   * The WebSocket is gone (closed, dead or failed): reconnect, report, and meanwhile send
   * pending messages over HTTP. Reported last, so that `active` is already false in the handler
   * if there are no attempts left.
   * @param {string} reason
   * @param {boolean} immediate reconnect without backoff
   */
  #transportLost(reason, immediate) {
    const wasWs = this.#via === 'websocket';
    const wasWelcomed = this.#welcomed;
    this.#dropTransport(reason === 'ping timeout' ? WsCode.HEARTBEAT : WsCode.NORMAL);
    if (wasWs) {
      this.#via = null;
      this.connected = false;
      if (reason === 'ping timeout') {
        this.#uploadNetwork.abort();
        this.#uploadNetwork = new AbortController();
      }
    } else if (!wasWelcomed) this.#onWsAttemptFailed();
    const failed = !wasWs && !wasWelcomed && this.#active && !this.connected;
    this.#scheduleReconnect(immediate || (wasWs && reason === 'transport replaced'));
    if (wasWs) this.#lifecycle('disconnect', reason);
    else if (failed) this.#lifecycle('connect_error', new Error(`connection failed: ${reason}`));
    if (this.#active) {
      this.#kickHttp();
      this.#poll();
    }
  }

  #onWsAttemptFailed() {
    this.#wsFailures++;
    if (this.#wsFailures >= this.#opts.pollAfter) this.#enterPollMode();
  }

  #enterPollMode() {
    if (!this.#opts.http || this.#pollMode) return;
    this.#stopPollTimer();
    this.#pollMode = true;
    this.#releasePoll(); // one that waits for answers would delay `connect`
    this.#poll();
  }

  #startPollTimer() {
    const ms = this.#opts.pollTimeout;
    if (!this.#opts.http || this.#pollMode || this.#pollTimer || !Number.isFinite(ms)) return;
    this.#pollTimer = setTimeout(() => {
      this.#pollTimer = null;
      if (this.#httpUsable()) this.#enterPollMode();
    }, ms);
  }

  #stopPollTimer() {
    if (this.#pollTimer) clearTimeout(this.#pollTimer);
    this.#pollTimer = null;
  }

  /**
   * @param {boolean} immediate
   * @param {number} [minDelay] ms, the `retryAfter` of a refusal
   */
  #scheduleReconnect(immediate, minDelay = 0) {
    this.#clearReconnect();
    if (!this.#active || this.#frozen || this.#resting()) return;
    if (this.#exhausted()) {
      // Long polling keeps the client connected, or is about to: its next failure decides.
      if (this.#pollMode && (this.#via === 'http' || this.#poller || this.#httpFailures === 0)) return;
      this.#giveUp();
      return;
    }
    const n = this.#attempts++;
    // added, not the maximum: clients refused together must not come back together
    const delay = Math.min(MAX_DELAY, minDelay + (immediate ? 0 : this.#backoff(n)));
    this.#reconnectAt = Date.now() + delay;
    this.#reconnectTimer = setTimeout(() => {
      this.#clearReconnect();
      if (this.#active && !this.#ws && !this.#frozen && !this.#resting()) this.#open();
    }, delay);
    this.#reconnectRefused = minDelay > 0;
  }

  /** Whether no more attempts to open the WebSocket are allowed. */
  #exhausted() {
    return !this.#opts.reconnection || this.#attempts >= this.#opts.reconnectionAttempts;
  }

  /** Stops trying to connect, until `connect()`. The session and the buffer are kept. */
  #giveUp() {
    this.#active = false;
    this.#listen(false);
    this.#stopPollTimer();
    this.#clearHttpRetry();
    this.#pollMode = false;
    this.#httpFailures = 0;
  }

  /** @param {number} attempt */
  #backoff(attempt) {
    const o = this.#opts;
    return Math.min(o.reconnectionDelayMax, o.reconnectionDelay * 2 ** attempt) *
      (1 - Math.random() * o.randomizationFactor);
  }

  #clearReconnect() {
    if (this.#reconnectTimer) clearTimeout(this.#reconnectTimer);
    this.#reconnectTimer = null;
    this.#reconnectRefused = false;
  }

  // ---------------------------------------------------------------- WebSocket receiving

  /** @param {string | ArrayBuffer} data */
  #onData(data) {
    this.#lastRecvAt = Date.now();
    let msg;
    try {
      /** @type {string | Uint8Array | null} */
      let encoded = typeof data === 'string' ? data : new Uint8Array(data);
      if (encoded[0] === FRAGMENT_MORE || encoded[0] === FRAGMENT_LAST) {
        encoded = this.#onFragment(/** @type {Uint8Array} */ (encoded));
        if (!encoded) return;
      }
      msg = decode(encoded);
    } catch {
      this.#transportLost('parse error', false);
      return;
    }
    if (!this.#welcomed) {
      if (msg[0] === T.WELCOME) this.#onWsWelcome(/** @type {Welcome} */ (msg[1]));
      else if (msg[0] === T.ERROR) this.#onWsRefused(refusedError(/** @type {any} */ (msg[1])));
      else this.#transportLost('parse error', false);
      return;
    }
    this.#onSessionMessage(msg, false);
  }

  /**
   * A fragment of a large message (PROTOCOL.md §3.2).
   * @param {Uint8Array} f
   * @returns {string | Uint8Array | null} the encoded message once it is complete
   */
  #onFragment(f) {
    if (this.#fragments.length === 0) this.#progressAt = this.#lastRecvAt;
    this.#fragments.push(f.subarray(1));
    this.#fragmentsSize += f.byteLength - 1;
    if (this.#fragmentsSize > this.#maxPayload) throw new RangeError('message exceeds maxPayload');
    if (f[0] === FRAGMENT_LAST) {
      const encoded = joinFragments(this.#fragments, this.#fragmentsSize);
      this.#fragments = [];
      this.#fragmentsSize = 0;
      return encoded;
    }
    if (this.#lastRecvAt - this.#progressAt >= progressInterval(this.#pingInterval, this.#pingTimeout)) {
      // the server's PING is stuck behind this message: show that we are alive (§7)
      this.#progressAt = this.#lastRecvAt;
      this.#unacked = 0;
      this.#rawSend([T.ACK, this.#inSeq]);
    }
    return null;
  }

  /** @param {Welcome} w */
  #onWsWelcome(w) {
    const r = this.#applyWelcome(w);
    if (!r) {
      this.#transportLost('parse error', false);
      return;
    }
    if (this.#connectTimer) clearTimeout(this.#connectTimer);
    this.#connectTimer = null;
    this.#welcomed = true;
    this.#wsWelcomes++;
    // retransmit everything unacknowledged, including what is still in flight over HTTP
    for (let i = this.#outHead; i < this.#out.length; i++) {
      const e = this.#out[i];
      this.#ws?.send(encodedEntry(e));
      e.sent = true;
    }
    this.#attempts = 0;
    this.#wsFailures = 0;
    this.#stopPollTimer();
    this.#pollMode = false;
    this.#releasePoll(); // everything comes over the WebSocket now
    // a delay of the HTTP transport (`retryAfter`) must not outlive the reason for it
    this.#clearHttpRetry();
    this.#httpFailures = 0;
    this.#more = false;
    this.#lastRecvAt = Date.now();
    const period = Math.max(10, Math.min(1000, (this.#pingInterval + this.#pingTimeout) >> 2));
    this.#liveTimer = setInterval(() => {
      if (Date.now() - this.#lastRecvAt > this.#pingInterval + this.#pingTimeout) {
        this.#transportLost('ping timeout', true);
      }
    }, period);
    this.#setConnected('websocket', r.restored);
    this.#restSoon();
  }

  /**
   * Enters the connected state (or switches its transport).
   * @param {'websocket' | 'http'} via
   * @param {boolean} restored the session existed before this WELCOME
   */
  #setConnected(via, restored) {
    if (this.connected && !this.#connectedOnce) {
      // The session was replaced while we were connected (long polling): report the loss.
      const epoch = this.#epoch;
      this.#via = null;
      this.connected = false;
      this.#lifecycle('disconnect', 'session lost');
      if (epoch !== this.#epoch) return; // disconnect() in the handler
    }
    const was = this.connected;
    this.#via = via;
    this.connected = true;
    this.id = this.#publicId;
    this.#wakeUploads();
    if (was) return;
    this.recovered = restored && this.#connectedOnce;
    this.lostReason = this.recovered ? undefined : this.#lostPending;
    this.#lostPending = undefined;
    this.#connectedOnce = true;
    this.#lifecycle('connect');
  }

  /**
   * Session-level part of WELCOME, for both transports. A different sid than ours means the
   * session was lost (or, before the first WELCOME, that the server rejected our ids).
   * `resumed: false` with our sid is the response of the request that created the session,
   * possibly arriving after another transport already attached: not a loss.
   * @param {Welcome} w
   * @returns {{ restored: boolean } | null} null when WELCOME is invalid
   */
  #applyWelcome(w) {
    if (typeof w?.sid !== 'string' || typeof w.token !== 'string' ||
        typeof w.id !== 'string' || !Number.isInteger(w.ack)) {
      return null;
    }
    const restored = this.#established && w.sid === this.#sid;
    if (w.sid !== this.#sid) {
      if (this.#established) this.#lostPending = typeof w.reason === 'string' ? w.reason : 'unknown';
      this.#resetSession();
    }
    if (w.ack > this.#outSeq) return null;
    this.#sid = w.sid;
    this.#token = w.token;
    this.#publicId = w.id;
    this.#create = false;
    if (!this.#established) {
      this.#established = true;
      this.#wakeUploads();
    }
    if (w.pingInterval > 0) this.#pingInterval = w.pingInterval;
    if (w.pingTimeout > 0) this.#pingTimeout = w.pingTimeout;
    if (w.maxPayload > 0) this.#maxPayload = w.maxPayload;
    this.#onAck(w.ack);
    // Re-sequencing is only safe while nothing of the session reached the server.
    if (!restored && w.ack === 0 && !this.#anySent()) this.#dropOversized();
    return { restored };
  }

  /**
   * ERROR over the WebSocket.
   * @param {Error & { retryAfter?: number }} err
   */
  #onWsRefused(err) {
    // A session created over HTTP since our HELLO makes the refusal out of date, also a final one.
    const stale = this.#httpWelcomes !== this.#httpWelcomesAtHello;
    const final = err.retryAfter === undefined;
    if (final && !stale) {
      this.#onRefused(err);
      return;
    }
    // The session ids and the buffer are kept. WebSockets do work here, so this does not count as a
    // failure that leads to long polling.
    this.#stopPollTimer();
    this.#dropTransport(WsCode.NORMAL);
    this.#scheduleReconnect(false, stale ? 0 : err.retryAfter);
    // The application would take an error without `retryAfter` for the end, so it gets one only if
    // there are no attempts left.
    if (final ? !this.#active : !this.connected) this.#lifecycle('connect_error', err);
  }

  /** The server has accepted us over HTTP: an earlier `retryAfter` no longer applies (PROTOCOL.md §4.3). */
  #endRefusal() {
    if (this.#httpRefused) {
      this.#clearHttpRetry();
      this.#flushHttp(); // at once: the server may be holding later messages for these
    }
    if (this.#reconnectRefused) this.#open();
  }

  /**
   * The server refused us for good.
   * @param {Error} err
   */
  #onRefused(err) {
    const wasConnected = this.connected;
    this.#active = false;
    this.#listen(false);
    this.#clearReconnect();
    this.#dropTransport(WsCode.NORMAL);
    this.#stopHttp();
    this.#via = null;
    this.connected = false;
    if (wasConnected) this.#lifecycle('disconnect', 'io server disconnect');
    this.#lifecycle('connect_error', err);
  }

  /**
   * CLOSE from the server: the session is over.
   * @param {number} code
   * @param {string} reason
   */
  #onClose(code, reason) {
    const wasConnected = this.connected;
    this.#via = null;
    this.connected = false;
    this.#dropTransport(WsCode.NORMAL);
    if (code === CloseCode.NORMAL) {
      this.#active = false;
      this.#listen(false);
      this.#endSession();
      if (wasConnected) this.#lifecycle('disconnect', 'io server disconnect');
      return;
    }
    // Session terminated by the server for another reason: start a new one later.
    this.#lostPending = reason || 'closed';
    this.#resetSession();
    this.#sid = this.#token = null;
    this.#ensureIds();
    if (this.#pollMode) this.#httpRetryAfter(this.#backoff(0)); // long polling reconnects by itself
    if (wasConnected) this.#attempts = 0; // as after any other loss of a connection
    this.#scheduleReconnect(false);
    if (wasConnected) this.#lifecycle('disconnect', reason || 'io server disconnect');
    else if (!this.#active) this.#lifecycle('connect_error', new Error(`connection failed: ${reason || 'closed'}`));
  }

  /**
   * A message of the session stream (after WELCOME), from either transport.
   * @param {unknown[]} msg
   * @param {boolean} viaHttp
   * @returns {boolean} false to stop processing the rest of an HTTP response
   */
  #onSessionMessage(msg, viaHttp) {
    switch (msg[0]) {
      case T.EVENT:
      case T.REQUEST:
      case T.REPLY:
      case T.FAIL: {
        const seq = /** @type {number} */ (msg[1]);
        if (seq <= this.#inSeq) {
          this.#scheduleAck();
          return true;
        }
        if (seq !== this.#inSeq + 1) {
          // never happens with a conforming server (it sends contiguous ranges)
          if (!viaHttp) this.#transportLost('sequence gap', true);
          return false;
        }
        this.#inSeq = seq;
        this.#scheduleAck();
        this.#dispatch(msg);
        return true;
      }
      case T.VOLATILE:
        this.#onEvent(/** @type {string} */ (msg[1]), msg.slice(2));
        return true;
      case T.ACK:
      case T.PONG:
        this.#onAck(/** @type {number} */ (msg[1]));
        return true;
      case T.PING:
        this.#onAck(/** @type {number} */ (msg[1]));
        if (this.#ws && !viaHttp) {
          this.#rawSend([T.PONG, this.#inSeq]);
          this.#unacked = 0;
        }
        return true;
      case T.CLOSE:
        this.#onClose(/** @type {number} */ (msg[1]), /** @type {string} */ (msg[2]));
        return false;
      default:
        if (!viaHttp) this.#transportLost('parse error', false);
        return false;
    }
  }

  /** @param {unknown[]} msg */
  #dispatch(msg) {
    switch (msg[0]) {
      case T.EVENT:
        this.#onEvent(/** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REQUEST:
        this.#onRequest(/** @type {number} */ (msg[1]), /** @type {string} */ (msg[2]), msg.slice(3));
        return;
      case T.REPLY:
        this.#answer(/** @type {number} */ (msg[2]), null, msg.slice(3));
        return;
      case T.FAIL: {
        const f = /** @type {{ code: string, message?: string, data?: unknown }} */ (msg[3]);
        this.#answer(/** @type {number} */ (msg[2]),
          new RemoteError(typeof f.message === 'string' ? f.message : f.code, f.data, f.code));
      }
    }
  }

  #onEvent(name, args) {
    if (RESERVED_EVENTS.has(name)) return;
    try {
      for (const fn of this.#any) fn.call(this, name, ...args);
      if (emitLocal.call(this, name, ...args)) return;
    } catch (err) {
      this.#report(err);
      return;
    }
    // Without a listener the event goes to the request handler. There is nobody to answer, so a
    // RemoteError, which is meant for the sender, is dropped.
    const onError = (err) => {
      if (!(err instanceof RemoteError)) this.#report(err);
    };
    try {
      const result = this.#handlers.get(name)?.apply(this, args);
      if (result && typeof result.then === 'function') result.then(undefined, onError);
    } catch (err) {
      onError(err);
    }
  }

  #onRequest(seq, name, args) {
    const epoch = this.#epoch; // an answer is only valid in the session of its request
    const handler = RESERVED_EVENTS.has(name) ? undefined : this.#handlers.get(name);
    if (handler) {
      let result;
      try {
        result = handler.apply(this, args);
      } catch (err) {
        this.#failRequest(epoch, seq, err);
        return;
      }
      if (result && typeof result.then === 'function') {
        result.then(
          (v) => this.#reply(epoch, seq, v === undefined ? [] : [v]),
          (err) => this.#failRequest(epoch, seq, err),
        );
      } else {
        this.#reply(epoch, seq, result === undefined ? [] : [result]);
      }
      return;
    }
    // onAny() listeners observe; they do not answer requests (NO_HANDLER without a listener)
    if (RESERVED_EVENTS.has(name) || !this.hasListeners(name)) {
      this.#sendAnswer(epoch, T.FAIL, [seq, { code: FailCode.NO_HANDLER, message: `no handler for "${name}"` }]);
      return;
    }
    let answered = false;
    const ack = (...reply) => {
      if (answered) return;
      answered = true;
      this.#reply(epoch, seq, reply);
    };
    try {
      for (const fn of this.#any) fn.call(this, name, ...args, ack);
      emitLocal.call(this, name, ...args, ack);
    } catch (err) {
      this.#report(err);
    }
  }

  #reply(epoch, seq, args) {
    try {
      this.#sendAnswer(epoch, T.REPLY, [seq, ...args]);
    } catch (err) {
      this.#report(err);
      this.#sendAnswer(epoch, T.FAIL, [seq, { code: FailCode.INTERNAL, message: 'reply could not be sent' }]);
    }
  }

  #failRequest(epoch, seq, err) {
    if (err instanceof RemoteError) {
      const failure = { code: FailCode.APP, message: err.message };
      if (err.data !== undefined) failure.data = err.data;
      this.#sendAnswer(epoch, T.FAIL, [seq, failure]);
      return;
    }
    this.#report(err);
    this.#sendAnswer(epoch, T.FAIL, [seq, { code: FailCode.INTERNAL, message: 'internal error' }]);
  }

  /**
   * @param {number} epoch of the session in which the request was received: in a later one the same
   *   seq names another request, so the answer is dropped (PROTOCOL.md §4.5)
   * @param {number} type REPLY or FAIL
   * @param {unknown[]} values
   */
  #sendAnswer(epoch, type, values) {
    if (epoch !== this.#epoch || (!this.#active && !this.#ws)) return;
    this.#sendReliable(type, prepareTail(values));
  }

  #answer(reqSeq, err, args) {
    const p = this.#pending.get(reqSeq);
    if (!p) return;
    this.#pending.delete(reqSeq);
    if (p.timer) clearTimeout(p.timer);
    this.#restSoon();
    try {
      p.cb(err, args);
    } catch (e) {
      this.#report(e);
    }
  }

  #report(err) {
    // Errors thrown by application handlers must not break the protocol state.
    queueMicrotask(() => {
      throw err;
    });
  }

  // ---------------------------------------------------------------- HTTP transport

  #httpUsable() {
    return this.#opts.http && this.#active && !this.#frozen && !this.#welcomed && !this.#resting() &&
      typeof globalThis.fetch === 'function';
  }

  /** Schedules sending of pending messages over HTTP (batched per tick). */
  #kickHttp() {
    if (this.#flushQueued || !this.#httpUsable()) return;
    this.#flushQueued = true;
    queueMicrotask(() => {
      this.#flushQueued = false;
      this.#flushHttp();
    });
  }

  /** Sends pending messages (not already in flight) in one HTTP batch. */
  #flushHttp() {
    if (!this.#httpUsable() || this.#httpRetryTimer || this.#httpBatches >= MAX_HTTP_IN_FLIGHT) return;
    // Messages of a batch (5 bytes of framing each) stay within maxPayload; the server accepts
    // bodies up to maxPayload + 64 KiB, which leaves room for HELLO (PROTOCOL.md §3.3).
    const limit = this.#established ? this.#maxPayload : DEFAULT_HTTP_LIMIT;
    /** @type {OutEntry[]} */
    const batch = [];
    let size = 0;
    for (let i = this.#outHead; i < this.#out.length; i++) {
      const e = this.#out[i];
      if (e.inFlight || e.size > limit) continue; // too large ones wait for the WebSocket / WELCOME
      if (batch.length > 0 && size + e.size + 5 > limit) break;
      batch.push(e);
      size += e.size + 5;
    }
    if (batch.length === 0) return;
    const hasRequests = batch.some((e) => e.type === T.REQUEST);
    this.#httpSend(batch, hasRequests ? this.#opts.httpWait : 0, false);
  }

  /** Whether the server has accepted a request of ours whose answer has not arrived. */
  #awaitsAnswer() {
    const buffered = this.#out[this.#outHead];
    for (const seq of this.#pending.keys()) return !buffered || seq < buffered.seq; // the oldest one
    return false;
  }

  /** Aborts the long poll in flight, which is not a failure. */
  #releasePoll() {
    const ctrl = this.#poller;
    this.#poller = null;
    ctrl?.abort();
  }

  /**
   * Keeps one poll in flight in fallback mode, while an answer is awaited and while there is more to
   * fetch. Only one: parallel polls would download the same messages.
   */
  #poll() {
    if (this.#poller || this.#httpRetryTimer || !this.#httpUsable()) return;
    if (!this.#pollMode) {
      // not `httpWait`: it may be 0, and then the polls would follow each other without a pause
      if (this.#awaitsAnswer()) this.#httpSend([], this.#pingInterval, true);
      else if (this.#more) this.#httpSend([], 0, true);
      return;
    }
    // Until a response has told us we are connected, ask for an immediate answer: a long poll
    // of a session with nothing to deliver would delay `connect` by a whole pingInterval.
    this.#httpSend([], this.connected ? this.#pingInterval : 0, true);
  }

  /**
   * @param {OutEntry[]} entries
   * @param {number} wait
   * @param {boolean} isPoll
   */
  async #httpSend(entries, wait, isPoll) {
    const epoch = this.#epoch;
    const wsWelcomes = this.#wsWelcomes;
    /** `sent` of the entries before this request. @type {boolean[] | null} */
    let wasSent = null;
    for (const e of entries) e.inFlight = true;
    const startedAt = Date.now();
    /** The server cannot have processed the batch. */
    let notDelivered = false;
    this.#httpInFlight++;
    if (entries.length > 0) this.#httpBatches++;
    const ctrl = new AbortController();
    this.#httpControllers.add(ctrl);
    const fetchesMore = isPoll && this.#more;
    if (isPoll) {
      this.#poller = ctrl;
      this.#more = false;
    }
    // Limits the time without progress, not the whole transfer (PROTOCOL.md §3.3 "Timeouts").
    /** @type {ReturnType<typeof setTimeout> | undefined} */
    let timer;
    const abortAfter = (ms) => {
      clearTimeout(timer);
      timer = setTimeout(() => ctrl.abort(), ms);
    };
    abortAfter(wait + this.#opts.timeout);
    let ok = false;
    /** The server refused us temporarily. @type {(Error & { retryAfter?: number }) | null} */
    let refused = null;
    let failure = 'invalid response';
    try {
      // Also when resuming: if the session is gone, the server authenticates a new one with it.
      const auth = await this.#resolveAuth();
      if (epoch !== this.#epoch) return; // the entries belong to the new session now
      if (ctrl.signal.aborted) throw new Error('aborted');
      const hello = this.#hello();
      this.#httpAcked = this.#inSeq;
      hello.wait = wait;
      if (auth !== undefined) hello.auth = auth;
      wasSent = entries.map((e) => e.sent);
      for (const e of entries) e.sent = true;
      const { body, binary } = encodeBatch([JSON.stringify([T.HELLO, hello]), ...entries.map(encodedEntry)]);
      abortAfter(wait + this.#opts.timeout + byteLength(body) / HTTP_MIN_UPLOAD_RATE);
      const res = await globalThis.fetch(this.#httpUrl, {
        method: 'POST',
        headers: { 'Content-Type': binary ? 'application/octet-stream' : 'text/plain;charset=UTF-8' },
        body,
        signal: ctrl.signal,
        cache: 'no-store',
        credentials: this.#opts.withCredentials ? 'include' : 'same-origin',
      });
      if (res.status !== 200) {
        notDelivered = REJECTED_STATUSES.has(res.status);
        throw new Error(`HTTP ${res.status}`);
      }
      const isBinary = (res.headers.get('content-type') ?? '').startsWith('application/octet-stream');
      const bytes = await readBytes(res, () => abortAfter(this.#opts.timeout));
      const data = isBinary ? bytes : new TextDecoder().decode(bytes);
      if (epoch !== this.#epoch) return;
      const msgs = decodeBatch(data);
      if (msgs[0]?.[0] === T.ERROR) {
        notDelivered = true;
        const err = refusedError(/** @type {any} */ (msgs[0][1]));
        // Another request or the WebSocket may have created the session since: then the refusal, also a
        // final one, is out of date and only means that this batch has to be sent again.
        if (hello.create && this.#established) throw err;
        if (err.retryAfter !== undefined) {
          refused = err;
          // the server only refuses to create sessions, so the one we were polling is gone
          if (this.#via === 'http') this.#httpDisconnected('session lost', err.retryAfter);
          throw err;
        }
        this.#onRefused(err);
        return;
      }
      ok = this.#onHttpResponse(msgs, entries);
    } catch (err) {
      ok = false;
      failure = err?.message ?? String(err);
      if (err?.name !== 'AbortError' && Date.now() - startedAt < HTTP_FAST_FAIL) notDelivered = true;
    } finally {
      clearTimeout(timer);
      // A WebSocket that opened during the request has sent all buffered messages, these included,
      // so the outcome of the request says nothing about them or about the state of the server.
      const superseded = wsWelcomes !== this.#wsWelcomes;
      if (notDelivered && wasSent && !superseded && epoch === this.#epoch) {
        entries.forEach((e, i) => (e.sent = wasSent[i]));
      }
      this.#httpControllers.delete(ctrl);
      this.#httpInFlight--;
      if (entries.length > 0) this.#httpBatches--;
      const released = isPoll && this.#poller !== ctrl;
      if (this.#poller === ctrl) this.#poller = null;
      if (epoch === this.#epoch) {
        for (const e of entries) e.inFlight = false;
        if (ok) {
          this.#httpFailures = 0;
          if (this.#more) this.#poll(); // not delayed by the resending below
          // what the response did not acknowledge is resent a bit later (server may be holding
          // it until a gap fills, or it waits for the WebSocket)
          const pending = entries.some((e) => this.#isBuffered(e));
          if (pending) this.#httpRetryAfter(HTTP_RESEND_DELAY);
          this.#kickHttp();
          this.#poll();
        } else if (superseded) {
          this.#kickHttp();
          this.#poll();
        } else if (this.#active && !released) {
          if (fetchesMore) this.#more = true;
          this.#onHttpFailure(failure, refused);
        }
      } else {
        // The session was replaced meanwhile, maybe by this very response: go on in the new one.
        if (ok) this.#httpFailures = 0;
        this.#kickHttp();
        this.#poll();
      }
    }
  }

  /**
   * @param {unknown[][]} msgs
   * @param {OutEntry[]} entries carried by the request
   * @returns {boolean} whether the response was valid
   */
  #onHttpResponse(msgs, entries) {
    const first = msgs[0];
    if (!first) return false;
    if (first[0] !== T.WELCOME) return false;
    const w = /** @type {Welcome} */ (first[1]);
    const r = this.#applyWelcome(w);
    if (!r) return false;
    this.#httpWelcomes++;
    this.#endRefusal(); // before the entries can be sent again
    for (const e of entries) e.inFlight = false;
    if (this.#pollMode && !this.#welcomed && this.#active && !this.#paused) {
      const epoch = this.#epoch;
      this.#setConnected('http', r.restored);
      if (epoch !== this.#epoch) return true; // disconnect() in a handler
    }
    for (let i = 1; i < msgs.length; i++) {
      if (!this.#onSessionMessage(msgs[i], true)) return true;
    }
    if (w.more && !this.#welcomed) this.#more = true;
    return true;
  }

  /**
   * @param {string} reason
   * @param {(Error & { retryAfter?: number }) | null} refused the temporary refusal, if it was one
   */
  #onHttpFailure(reason, refused) {
    const minDelay = refused?.retryAfter ?? 0;
    this.#httpFailures++;
    if (this.#via === 'http' && this.#httpFailures >= 2) {
      const epoch = this.#epoch;
      this.#httpDisconnected('transport error');
      if (epoch !== this.#epoch) return; // disconnect() in the handler
    }
    // Neither transport works and the WebSocket is not going to be tried again.
    if (this.#pollMode && !this.connected && !this.#frozen && !this.#ws && !this.#reconnectTimer &&
        !this.#poller && this.#exhausted()) {
      this.#giveUp();
      this.#lifecycle('connect_error', refused ?? new Error(`connection failed: ${reason}`));
      return; // the handler may have called connect()
    }
    if (!this.#active) return;
    const n = Math.min(this.#httpFailures, 5);
    this.#httpRetryAfter(minDelay + Math.min(5000, 250 * 2 ** n) * (1 - Math.random() * 0.5), minDelay > 0);
    // without long polling, the attempt to open the WebSocket reports it
    if (refused && this.#pollMode && !this.connected) this.#lifecycle('connect_error', refused);
  }

  /**
   * The connection by long polling is lost.
   * @param {string} reason
   * @param {number} [minDelay] ms before the next attempt
   */
  #httpDisconnected(reason, minDelay = 0) {
    this.#via = null;
    this.connected = false;
    if (!this.#ws && !this.#reconnectTimer) {
      // The WebSocket was given up because polling worked. As after the loss of a WebSocket, all
      // attempts are available again.
      this.#attempts = 0;
      this.#scheduleReconnect(false, minDelay);
    }
    this.#lifecycle('disconnect', reason);
  }

  /**
   * @param {number} delay ms
   * @param {boolean} [refused] the server asked for the delay (`retryAfter`)
   */
  #httpRetryAfter(delay, refused = false) {
    delay = Math.min(MAX_DELAY, delay);
    const at = Date.now() + delay;
    if (this.#httpRetryTimer) {
      // only a refusal extends a delay that is already running
      if (!refused || at <= this.#httpRetryAt) return;
      this.#clearHttpRetry();
    }
    this.#httpRetryAt = at;
    this.#httpRefused = refused;
    this.#httpRetryTimer = setTimeout(() => {
      this.#clearHttpRetry();
      this.#kickHttp();
      this.#poll();
    }, delay);
  }

  #clearHttpRetry() {
    if (this.#httpRetryTimer) clearTimeout(this.#httpRetryTimer);
    this.#httpRetryTimer = null;
    this.#httpRefused = false;
  }

  #retryHttpNow() {
    this.#clearHttpRetry();
    this.#kickHttp();
    this.#poll();
  }

  /** Aborts HTTP requests and timers. */
  #stopHttp() {
    for (const c of this.#httpControllers) c.abort();
    this.#httpControllers.clear();
    this.#clearHttpRetry();
    if (this.#httpAckTimer) clearTimeout(this.#httpAckTimer);
    this.#httpAckTimer = null;
    this.#more = false;
    this.#stopPollTimer();
    this.#pollMode = false;
    this.#poller = null;
    this.#httpFailures = 0;
  }

  /** The server may have a session for us (even if its WELCOME has not arrived yet). */
  #sessionMayExist() {
    return this.#established || this.#httpInFlight > 0 || this.#anySent();
  }

  /** Whether a buffered message has been transmitted in the current session. */
  #anySent() {
    for (let i = this.#outHead; i < this.#out.length; i++) if (this.#out[i].sent) return true;
    return false;
  }

  /**
   * Tells the server the session is over with a closing HTTP batch. With `create` the server
   * finishes creating the session first (concurrent creates are serialized), then closes it;
   * without it, a session that is already gone is not recreated (PROTOCOL.md §3.3).
   * @param {boolean} beacon use navigator.sendBeacon (page unload)
   */
  #sendCloseOverHttp(beacon) {
    if (!this.#opts.http || !this.#sid) return;
    const body = JSON.stringify([[T.HELLO, this.#hello()], [T.CLOSE, CloseCode.NORMAL, '']]);
    try {
      const nav = /** @type {any} */ (globalThis.navigator);
      if (beacon && typeof nav?.sendBeacon === 'function') {
        nav.sendBeacon(this.#httpUrl, new Blob([body], { type: 'text/plain;charset=UTF-8' }));
      } else if (typeof globalThis.fetch === 'function') {
        globalThis.fetch(this.#httpUrl, {
          method: 'POST',
          body,
          headers: { 'Content-Type': 'text/plain;charset=UTF-8' },
          keepalive: true,
          credentials: this.#opts.withCredentials ? 'include' : 'same-origin',
        }).catch(() => {});
      }
    } catch {
      // best effort
    }
  }

  // ---------------------------------------------------------------- acks and buffer

  #scheduleAck() {
    if (!this.#welcomed) { // over HTTP the next HELLO carries the ack
      this.#httpAckTimer ??= setTimeout(() => {
        this.#httpAckTimer = null;
        this.#flushHttpAck();
      }, HTTP_ACK_DELAY);
      return;
    }
    if (++this.#unacked >= this.#opts.ackThreshold) {
      this.#flushAck();
    } else if (!this.#ackTimer) {
      this.#ackTimer = setTimeout(() => {
        this.#ackTimer = null;
        this.#flushAck();
      }, this.#opts.ackDelay);
    }
  }

  #flushAck() {
    if (this.#ackTimer) clearTimeout(this.#ackTimer);
    this.#ackTimer = null;
    if (this.#unacked === 0 || !this.#ws || !this.#welcomed) return;
    this.#unacked = 0;
    this.#rawSend([T.ACK, this.#inSeq]);
  }

  /**
   * Acknowledges messages that came in the response of a batch while a long poll is held: without
   * another request the server would send them again in that poll.
   */
  #flushHttpAck() {
    if (!this.#poller || this.#httpAcked >= this.#inSeq || this.#httpRetryTimer || !this.#httpUsable()) return;
    this.#httpSend([], 0, false);
  }

  /** @param {number} n */
  #onAck(n) {
    if (n > this.#outSeq) {
      if (this.#ws) this.#transportLost('parse error', false);
      return;
    }
    const out = this.#out;
    let head = this.#outHead;
    while (head < out.length && out[head].seq <= n) {
      this.#outBytes -= out[head].size;
      out[head] = undefined; // release the payload now, not at the next compaction
      head++;
    }
    if (head === out.length) {
      this.#out = [];
      head = 0;
    } else if (head > 1024 && head > out.length >>> 1) {
      this.#out = out.slice(head);
      head = 0;
    }
    this.#outHead = head;
    this.#restSoon();
  }

  /** @param {OutEntry} e */
  #isBuffered(e) {
    const h = this.#out[this.#outHead];
    return h !== undefined && e.seq >= h.seq && this.#out[this.#outHead + (e.seq - h.seq)] === e;
  }

  /** Buffered messages larger than the server's limit can never be delivered. */
  #dropOversized() {
    const max = this.#maxPayload;
    if (max === Infinity) return;
    const live = this.#out.slice(this.#outHead);
    if (!live.some((e) => e.size > max)) return;
    const keep = live.filter((e) => e.size <= max);
    for (const e of live) {
      if (e.size <= max) continue;
      if (this.#pending.has(e.seq)) this.#answer(e.seq, new RangeError(`message exceeds maxPayload (${max} bytes)`));
    }
    this.#renumber(keep);
  }

  /**
   * After a session loss (PROTOCOL.md §8.3): keep messages never transmitted (re-sequenced),
   * drop transmitted-but-unacknowledged ones unless `resendUnacked`, fail their requests.
   */
  #resetSession() {
    this.#epoch++;
    this.#poller = null; // a poll of the old session is of no use
    this.#more = false;
    const keep = [];
    const dropped = [];
    for (let i = this.#outHead; i < this.#out.length; i++) {
      const e = this.#out[i];
      if (e.type !== T.EVENT && e.type !== T.REQUEST) continue;
      if (!e.sent || this.#opts.resendUnacked) keep.push(e);
      // dropped requests are reported by rejecting them with SessionLostError
      else if (e.type === T.EVENT) dropped.push(e);
    }
    const kept = new Set(keep.map((e) => e.seq));
    for (const [seq, p] of [...this.#pending]) {
      if (kept.has(seq)) continue;
      this.#pending.delete(seq);
      if (p.timer) clearTimeout(p.timer);
      try {
        p.cb(new SessionLostError());
      } catch (err) {
        this.#report(err);
      }
    }
    this.#inSeq = 0;
    this.#httpAcked = 0;
    this.#unacked = 0;
    this.#renumber(keep);
    this.#established = false;
    this.#connectedOnce = false;
    if (dropped.length && this.#opts.onDrop) {
      try {
        this.#opts.onDrop(dropped.map((e) => ({ event: /** @type {string} */ (e.event), args: e.args ?? [] })));
      } catch (err) {
        this.#report(err);
      }
    }
  }

  /**
   * Replaces the outbound buffer with `entries`, numbered from 1, moving their pending requests.
   * @param {OutEntry[]} entries
   */
  #renumber(entries) {
    const pending = new Map();
    let seq = 0;
    let bytes = 0;
    for (const e of entries) {
      const p = this.#pending.get(e.seq);
      e.seq = ++seq;
      const data = encodeWithTail(e.type, e.seq, e.tail);
      e.size = byteLength(data);
      if (typeof data !== 'string') {
        e.bin = data;
        e.tail = rebaseAttachments(e.tail, data);
      }
      e.sent = false;
      e.inFlight = false;
      bytes += e.size;
      if (p) {
        p.seq = e.seq;
        pending.set(e.seq, p);
      }
    }
    // pending requests not in `entries` were failed by the caller
    this.#pending = pending;
    this.#out = entries;
    this.#outHead = 0;
    this.#outBytes = bytes;
    this.#outSeq = seq;
  }

  /** Forgets the session completely (explicit disconnect). */
  #endSession() {
    this.#epoch++;
    this.#uploadStop.abort(new SessionLostError());
    this.#uploadStop = new AbortController();
    this.#stopHttp();
    this.#lostPending = undefined;
    this.lostReason = undefined;
    const pending = [...this.#pending.values()];
    this.#pending.clear();
    for (const p of pending) {
      if (p.timer) clearTimeout(p.timer);
      try {
        p.cb(new SessionLostError());
      } catch (err) {
        this.#report(err);
      }
    }
    this.#out = [];
    this.#outHead = 0;
    this.#outBytes = 0;
    this.#outSeq = 0;
    this.#inSeq = 0;
    this.#httpAcked = 0;
    this.#unacked = 0;
    this.#sid = this.#token = null;
    this.#established = false;
    this.#connectedOnce = false;
    this.#via = null;
    this.connected = false;
    this.recovered = false;
  }

  /**
   * Queues a reliable message and sends it if possible.
   * @param {number} type
   * @param {import('../shared/codec.js').Tail} tail
   * @param {string} [event]
   * @param {unknown[]} [args]
   * @returns {number} seq
   */
  #sendReliable(type, tail, event, args) {
    const seq = this.#outSeq + 1;
    const data = encodeWithTail(type, seq, tail);
    const size = byteLength(data);
    if (size > this.#maxPayload) throw new RangeError(`message exceeds maxPayload (${this.#maxPayload} bytes)`);
    const o = this.#opts;
    if (this.#out.length - this.#outHead >= o.maxBufferedMessages || this.#outBytes + size > o.maxBufferedBytes) {
      throw new RangeError('dxsocket send buffer is full');
    }
    this.#outSeq = seq;
    const bin = typeof data === 'string' ? undefined : data;
    /** @type {OutEntry} */
    const entry = {
      seq, type, tail: bin ? rebaseAttachments(tail, bin) : tail, bin, size, sent: false, inFlight: false,
    };
    if (o.onDrop) {
      entry.event = event;
      entry.args = args;
    }
    this.#out.push(entry);
    this.#outBytes += size;
    if (this.#ws && this.#welcomed) {
      this.#ws.send(data);
      entry.sent = true;
    } else {
      this.#openDuringPause();
      this.#kickHttp();
    }
    return seq;
  }

  // ---------------------------------------------------------------- uploads

  /**
   * Sends a file: a `Blob` / `File` of any size, or bytes. It goes in parts over HTTP next to the messages, is
   * continued after a lost connection or session, and is limited only by the server (PROTOCOL.md §3.4). Several
   * uploads at a time wait for each other beyond `maxUploads`.
   * @param {string} name of the handler (`io.handleUpload(name, ...)`)
   * @param {Blob | ArrayBuffer | ArrayBufferView | string} data
   * @param {import('./upload.js').UploadParams} [params]
   * @returns {Promise<any> & { id: string }} resolves with the result of the handler. Rejects with RemoteError
   *   (refused or failed), SessionLostError (`disconnect()`), or the reason of `params.signal`. `id`: pass it to
   *   continue the upload after a reload of the page
   */
  upload(name, data, params = {}) {
    if (!this.#opts.http || typeof globalThis.fetch !== 'function') throw new Error('uploads need the HTTP transport');
    const url = new URL(this.#httpUrl);
    url.searchParams.set('upload', '1');
    const { signal } = this.#uploadStop;
    /** @type {import('./upload.js').UploadLink} */
    const link = {
      url: url.toString(),
      credentials: this.#opts.withCredentials ? 'include' : 'same-origin',
      signal,
      network: () => this.#uploadNetwork.signal,
      session: async () => {
        while (!this.#established) await new Promise((resolve) => this.#uploadWaiters.add(() => resolve(undefined)));
        return { sid: /** @type {string} */ (this.#sid), token: /** @type {string} */ (this.#token) };
      },
      pause: (attempt) => new Promise((resolve) => {
        const end = () => {
          clearTimeout(timer);
          this.#uploadWaiters.delete(end);
          resolve(undefined);
        };
        const timer = setTimeout(end, this.#backoff(attempt));
        this.#uploadWaiters.add(end);
      }),
    };
    return startUpload(link, name, data, { ...params, turn: () => this.#uploadTurn() });
  }

  /** @returns {Promise<() => void>} waits for a free place; call the result to give it back */
  async #uploadTurn() {
    if (this.#uploadsActive >= this.#opts.maxUploads) {
      await new Promise((resolve) => this.#uploadQueue.push(() => resolve(undefined)));
    } else {
      this.#uploadsActive++;
      this.#openDuringPause();
    }
    return () => {
      const next = this.#uploadQueue.shift();
      if (next) next(); // gets our place
      else this.#uploadsActive--;
      this.#restSoon();
    };
  }

  #wakeUploads() {
    const waiters = [...this.#uploadWaiters];
    this.#uploadWaiters.clear();
    for (const wake of waiters) wake();
  }

  /** @param {unknown[]} msg control message */
  #rawSend(msg) {
    try {
      this.#ws?.send(JSON.stringify(msg));
    } catch {
      // the transport is closing; the close handler takes over
    }
  }

  // ---------------------------------------------------------------- page lifecycle

  #onVisibility = () => {
    if (globalThis.document?.visibilityState === 'visible') this.probe();
  };

  #onPageShow = (/** @type {PageTransitionEvent} */ e) => {
    if (!e.persisted) return;
    this.#frozen = false;
    this.probe();
  };

  #onPageHide = (/** @type {PageTransitionEvent} */ e) => {
    if (e.persisted) {
      // Into bfcache: keep the session, drop the transports, resume on pageshow.
      this.#frozen = true;
      if (!this.#reconnectRefused) this.#clearReconnect(); // `retryAfter` still applies on pageshow
      this.#stopPollTimer();
      for (const c of this.#httpControllers) c.abort();
      const wasConnected = this.connected;
      this.#dropTransport(WsCode.NORMAL);
      this.#via = null;
      this.connected = false;
      if (wasConnected) this.#lifecycle('disconnect', 'transport close');
      return;
    }
    // Leaving for good: free the session on the server right away. Browsers do not reliably
    // deliver WebSocket frames during unload, so a beacon goes too, and first: a send on a
    // WebSocket of a closing page can abort the handler (Firefox). A closing batch for a session
    // that is already closed does nothing (PROTOCOL.md §3.3, §8.2).
    if (this.#sessionMayExist()) this.#sendCloseOverHttp(true);
    if (this.#ws && this.#welcomed) this.#rawSend([T.CLOSE, CloseCode.NORMAL, '']);
  };

  #onProbeEvent = () => this.probe();

  /** @param {boolean} on */
  #listen(on) {
    if (!this.#opts.lifecycle || on === this.#listening) return;
    const win = typeof window !== 'undefined' ? window : null;
    const doc = typeof document !== 'undefined' ? document : null;
    if (!win || !doc) return;
    this.#listening = on;
    const m = on ? 'addEventListener' : 'removeEventListener';
    doc[m]('visibilitychange', this.#onVisibility);
    doc[m]('resume', this.#onProbeEvent);
    win[m]('online', this.#onProbeEvent);
    win[m]('pageshow', this.#onPageShow);
    win[m]('pagehide', this.#onPageHide);
    /** @type {any} */ (globalThis.navigator)?.connection?.[m]?.('change', this.#onProbeEvent);
  }

  // ---------------------------------------------------------------- public API

  #lifecycle(event, ...args) {
    try {
      emitLocal.call(this, event, ...args);
    } catch (err) {
      this.#report(err);
    }
  }

  /**
   * Sends an event. With a trailing function argument it becomes a request: the function gets
   * the reply arguments (with `timeout()`: `(err, ...args)`; without it, it is not called if the
   * request fails). Emits while disconnected are buffered and delivered after (re)connecting.
   * @param {string} event
   * @param {...unknown} args
   * @returns {this}
   */
  emit(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#flagTimeout;
    const volatile = this.#flagVolatile;
    this.#flagTimeout = 0;
    this.#flagVolatile = false;
    if (typeof args[args.length - 1] === 'function') {
      const fn = /** @type {Function} */ (args.pop());
      this.#request(event, args, timeout, timeout > 0
        ? (err, reply = []) => fn(err, ...reply)
        : (err, reply = []) => { if (!err) fn(...reply); });
      return this;
    }
    if (volatile) {
      const ws = this.#ws;
      if (ws && this.#welcomed && ws.bufferedAmount < 1024 * 1024) {
        const data = encodeWithTail(T.VOLATILE, null, prepareTail([event, ...args]));
        if (byteLength(data) <= this.#maxPayload) ws.send(data);
      }
      return this;
    }
    this.#sendReliable(T.EVENT, prepareTail([event, ...args]), event, args);
    return this;
  }

  /** socket.io alias: `emit("message", ...args)`. */
  send(...args) {
    return this.emit('message', ...args);
  }

  /**
   * Sends a request; resolves with the first reply argument. Rejects with RemoteError,
   * TimeoutError (see `timeout()`), SessionLostError or RangeError (too large / buffer full).
   * @param {string} event
   * @param {...unknown} args
   * @returns {Promise<any>}
   */
  request(event, ...args) {
    if (RESERVED_EVENTS.has(event)) throw new Error(`"${event}" is a reserved event name`);
    const timeout = this.#flagTimeout;
    this.#flagTimeout = 0;
    this.#flagVolatile = false;
    return new Promise((resolve, reject) => {
      try {
        this.#request(event, args, timeout, (err, reply = []) => (err ? reject(err) : resolve(reply[0])));
      } catch (err) {
        reject(err);
      }
    });
  }

  /** socket.io-compatible alias of `request`. */
  emitWithAck(event, ...args) {
    return this.request(event, ...args);
  }

  #request(event, args, timeout, cb) {
    const tail = prepareTail([event, ...args]);
    /** @type {Pending} */
    const p = { seq: this.#outSeq + 1, cb, timer: null };
    this.#pending.set(p.seq, p);
    try {
      this.#sendReliable(T.REQUEST, tail, event, args);
    } catch (err) {
      this.#pending.delete(p.seq);
      throw err;
    }
    if (timeout > 0) {
      p.timer = setTimeout(() => {
        if (this.#pending.get(p.seq) !== p) return;
        this.#pending.delete(p.seq);
        this.#restSoon();
        cb(new TimeoutError());
      }, timeout);
    }
  }

  /**
   * Sets a timeout for the next request (`emit` with a callback, `request`).
   * @param {number} ms
   * @returns {this}
   */
  timeout(ms) {
    this.#flagTimeout = ms;
    return this;
  }

  /** The next emit is dropped unless it can be sent over the WebSocket right now. */
  get volatile() {
    this.#flagVolatile = true;
    return this;
  }

  compress() {
    return this;
  }

  /**
   * Registers a handler for requests from the server: its return value (or resolved value) is
   * the reply; a thrown RemoteError is sent as `FAIL APP`, other errors as `FAIL INTERNAL`. Also
   * called, without a reply, for events that have no `on()` listener (a RemoteError is ignored then).
   * @param {string} name
   * @param {(...args: any[]) => unknown} fn
   * @returns {this}
   */
  handle(name, fn) {
    this.#handlers.set(name, fn);
    return this;
  }

  /** @returns {this} */
  unhandle(name) {
    this.#handlers.delete(name);
    return this;
  }

  onAny(fn) {
    this.#any = [...this.#any, fn];
    return this;
  }

  prependAny(fn) {
    this.#any = [fn, ...this.#any];
    return this;
  }

  offAny(fn) {
    this.#any = fn ? this.#any.filter((f) => f !== fn) : [];
    return this;
  }

  listenersAny() {
    return [...this.#any];
  }

  /** Number of messages waiting for acknowledgement (or for a connection). */
  get bufferedCount() {
    return this.#out.length - this.#outHead;
  }
}
