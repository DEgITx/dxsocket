// TCP proxy for failure injection: kill connections, or black-hole them (keep TCP open but
// stop forwarding — what a sleeping phone or a dead NAT mapping looks like), or slow them down.

import { createServer, connect } from 'node:net';

/**
 * @param {number} targetPort
 */
export async function startProxy(targetPort) {
  /** @type {Set<{ client: import('node:net').Socket, upstream: import('node:net').Socket }>} */
  const pairs = new Set();
  let blackhole = false;
  let refuse = false;
  let rate = 0;
  const bytes = { up: 0, down: 0 };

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
    const forward = (from, to, dir) => from.on('data', (d) => {
      if (blackhole || pair.dead) return;
      const write = (data) => {
        bytes[dir] += data.length;
        to.write(data);
      };
      if (!rate) {
        write(d);
        return;
      }
      from.pause(); // backpressure: the sender sees a slow network, not a fast proxy
      // in small pieces: a slow network is a trickle, not silence followed by a burst
      const next = (offset) => {
        if (offset >= d.length) return from.resume();
        const piece = d.subarray(offset, offset + Math.ceil((rate || d.length) / 20));
        setTimeout(() => {
          if (pair.dead || to.destroyed) return;
          write(piece);
          next(offset + piece.length);
        }, rate ? (piece.length / rate) * 1000 : 0);
      };
      next(0);
    });
    forward(client, upstream, 'up');
    forward(upstream, client, 'down');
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
    /** Bytes forwarded from (`up`) and to (`down`) clients. */
    bytes,
    /**
     * Limits the speed of every connection in each direction, 0: no limit.
     * @param {number} bytesPerSecond
     */
    throttle(bytesPerSecond) {
      rate = bytesPerSecond;
    },
    /**
     * Destroys proxied connections (both sides see a reset).
     * @param {number} [fraction] share of connections to kill, chosen at random
     */
    kill(fraction = 1) {
      for (const { client, upstream } of [...pairs]) {
        if (fraction < 1 && Math.random() >= fraction) continue;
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
     * @param {number} ms
     * @param {number} [fraction] share of connections to stall, chosen at random
     */
    stall(ms, fraction = 1) {
      for (const pair of pairs) {
        if (pair.dead || (fraction < 1 && Math.random() >= fraction)) continue;
        pair.dead = true;
        setTimeout(() => {
          pairs.delete(pair);
          pair.client.destroy();
          pair.upstream.destroy();
        }, ms).unref();
      }
    },
    /** New connections go to another port (the server was restarted). */
    retarget(port) {
      targetPort = port;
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
