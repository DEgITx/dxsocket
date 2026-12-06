import { Socket } from './socket.js';

/**
 * Creates a socket.
 *
 *   io()                                  same origin, namespace "/"
 *   io('/admin')                          same origin, namespace "/admin"
 *   io('https://example.com/admin', opts) namespace "/admin" on example.com
 *
 * The endpoint path is `opts.path` (default "/dxsocket"), not the URL path.
 * @param {string | import('./socket.js').ClientOptions} [uri]
 * @param {import('./socket.js').ClientOptions} [opts]
 * @returns {Socket}
 */
export function io(uri, opts) {
  if (uri !== undefined && typeof uri !== 'string') {
    opts = uri;
    uri = undefined;
  }
  opts = opts ?? {};
  const loc = globalThis.location;
  if (uri === undefined && !loc) throw new Error('dxsocket: a URL is required outside browsers');
  const u = new URL(uri ?? '/', loc?.href);
  let ns = u.pathname.replace(/\/+$/, '') || '/';
  const proto = u.protocol === 'https:' || u.protocol === 'wss:' ? 'wss:' : 'ws:';
  const path = '/' + (opts.path ?? '/dxsocket').replace(/^\/+|\/+$/g, '');
  const query = new URLSearchParams(u.search);
  for (const [k, v] of Object.entries(opts.query ?? {})) query.set(k, String(v));
  const qs = query.toString();
  return new Socket(`${proto}//${u.host}${path}${qs ? `?${qs}` : ''}`, ns, opts);
}

export { Socket };
export { RemoteError, TimeoutError, SessionLostError } from '../shared/errors.js';
export default io;
