// TCP proxy for failure injection: kill connections, or black-hole them (keep TCP open but
// stop forwarding — what a sleeping phone or a dead NAT mapping looks like).

import { createServer, connect } from 'node:net';

/**
 * @param {number} targetPort
 */
export async function startProxy(targetPort) {
  /** @type {Set<{ client: import('node:net').Socket, upstream: import('node:net').Socket }>} */
  const pairs = new Set();
  let blackhole = false;
  let refuse = false;

  const server = createServer((client) => {
    if (refuse) {
      client.destroy();
      return;
    }
    const upstream = connect(targetPort, '127.0.0.1');
    const pair = { client, upstream };
    pairs.add(pair);
    // A dead (stalled) pair does not propagate closes either: each side only learns about the
    // failure by its own timeouts, like with a real half-open TCP connection.
    const dropFrom = (side) => () => {
      if (pair.dead) {
        side.destroy();
        if (client.destroyed && upstream.destroyed) pairs.delete(pair);
        return;
      }
      pairs.delete(pair);
      client.destroy();
      upstream.destroy();
    };
    client.on('data', (d) => { if (!blackhole && !pair.dead) upstream.write(d); });
    upstream.on('data', (d) => { if (!blackhole && !pair.dead) client.write(d); });
    client.on('close', dropFrom(client));
    upstream.on('close', dropFrom(upstream));
    client.on('error', dropFrom(client));
    upstream.on('error', dropFrom(upstream));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const { port } = /** @type {import('node:net').AddressInfo} */ (server.address());

  return {
    port,
    /** Number of live proxied connections. */
    get connections() {
      return pairs.size;
    },
    /** Destroys every proxied connection (both sides see a reset). */
    kill() {
      for (const { client, upstream } of [...pairs]) {
        client.destroy();
        upstream.destroy();
      }
    },
    /** Stops (true) or resumes (false) forwarding data on all connections, without closing them. */
    blackhole(on) {
      blackhole = on;
    },
    /**
     * Current connections go silent for good (half-open TCP) and are destroyed after `ms`;
     * new connections are not affected.
     */
    stall(ms) {
      for (const pair of pairs) {
        pair.dead = true;
        setTimeout(() => {
          pairs.delete(pair);
          pair.client.destroy();
          pair.upstream.destroy();
        }, ms).unref();
      }
    },
    /** Refuses new connections. */
    refuse(on) {
      refuse = on;
    },
    close() {
      this.kill();
      return new Promise((r) => server.close(() => r()));
    },
  };
}
