# dxsocket wire protocol — version 1

> **Status: DRAFT.** The format may change until the 1.0 release. Every change to the wire
> format MUST be reflected here first; this document is the source of truth for the
> JavaScript, C++ and Java implementations.

The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are to be read as in RFC 2119.

---

## 1. Goals

1. **Easy to implement** in any language that has a WebSocket client and a JSON parser. A
   minimal client (WebSocket only) is a few hundred lines.
2. **Reliable delivery across reconnects.** Within one session every event, request and reply
   is delivered **exactly once and in order**, in both directions, even if the underlying
   connections drop many times (mobile app backgrounded, browser tab frozen, Wi-Fi ↔ LTE switch).
3. **Explicit session loss.** When state cannot be preserved, both peers learn about it
   explicitly. There is no "maybe recovered" state.
4. **Fast start, no dead time.** Requests do not wait for a WebSocket to come up: while it is
   connecting or reconnecting they travel over plain HTTP requests within the same session.
5. **Cheap broadcasts.** The part of a message that differs per recipient is a short prefix, so
   a broadcast payload is serialized once.

## 2. Concepts

| Term | Meaning |
|---|---|
| **Session** | The logical connection between a client and a server. Identified on the wire by `sid`, protected by a secret `token`; the application knows it by its public `id` (§4.2). Holds the sequence counters, the outbound buffers and the application state (rooms, data). Outlives transports. |
| **Transport** | A way to carry messages: a **WebSocket** connection (§3.2, required) or **HTTP** requests (§3.3, optional for clients). At most one WebSocket is attached to a session at a time; HTTP requests can be used at any moment in addition to it. |
| **Reliable message** | `EVENT`, `REQUEST`, `REPLY` or `FAIL`. Has a sequence number, is buffered by the sender until acknowledged and retransmitted when needed. |
| **Upload** | A file sent in parts next to the messages (§3.4). Outlives sessions. |
| **Volatile message** | `VOLATILE`. No sequence number, never buffered or retransmitted; may be lost. |
| **Control message** | `HELLO`, `WELCOME`, `ERROR`, `ACK`, `PING`, `PONG`, `CLOSE`. |
| **seq** | Sequence number of a reliable message. Counted per session **and per direction**, starts at `1`, increases by exactly `1`. Integer in `[1, 2^53-1]` (use 64-bit integers in C++/Java). |
| **ack** | Cumulative acknowledgement. `ack = n` means: "I have accepted every reliable message with `seq ≤ n`". `0` means nothing accepted yet. |
| **Accepted** | The message was handed to the application (its handler was invoked). Completion of an async handler is *not* awaited. |

Because every reliable message is identified by `seq` and duplicates are discarded, **any
transport may carry any reliable message any number of times**: retransmitting is always safe.

## 3. Transports and encoding

### 3.1 Message encoding

A message is a JSON **array** whose first element is the integer message type (§4).

**Text form** — UTF-8 JSON:

```
[2,17,"chat:message",{"text":"hi"}]
```

**Binary form** — used when the arguments contain binary data. All integers big-endian:

```
offset   size   field
0        1      format       = 0x01 (JSON + attachments). 0x02 and 0x03 are fragments
                             (§3.2). Other values reserved.
1        4      jsonLength   uint32
5        N      json         UTF-8 JSON array, same as the text form, with placeholders
5+N      4      len0         uint32, length of attachment 0
...      len0   bytes0
...      4      len1         uint32
...      len1   bytes1
...             (repeated until the end of the message)
```

- A **placeholder** is a JSON object with exactly one member: `{"$bin": i}`, where `i` is the
  0-based attachment index. The receiver replaces it with the attachment bytes
  (`Buffer`/`Uint8Array` in JS, `std::vector<uint8_t>`/`QByteArray` in C++, `byte[]` in Java).
- Placeholders MAY appear only inside event / reply arguments, at any depth.
- Every attachment MUST be referenced exactly once. An index out of range, a missing or a
  duplicated reference is a protocol error.
- Senders MUST use the text form when there are no binary values.
- Limitation: inside a *binary* message an application object of the exact shape
  `{"$bin": <integer>}` cannot be represented. In text messages it is an ordinary object.

### 3.2 WebSocket transport

- RFC 6455 at a server-configurable path, default `/dxsocket`.
- The client MUST offer the subprotocol **`dxsocket.1`** (`Sec-WebSocket-Protocol`). The server
  MUST select it and MUST reject the upgrade (HTTP 400) if it is not offered.
- The query string is free for application use; servers expose it to the application.
  Authentication data SHOULD be sent in `HELLO.auth`, not in the URL.
- Every protocol message is exactly **one WebSocket data message**: text form → text message,
  binary form → binary message. The only exception are fragments, see below. WebSocket
  fragmentation is allowed and irrelevant.
- `permessage-deflate` MAY be negotiated as usual; it is invisible to this protocol.
- The first message on the transport is `HELLO`; the client MUST NOT send anything else before
  it receives `WELCOME` or `ERROR`. The server MUST close the transport if `HELLO` does not
  arrive within its `connectTimeout` (implementation default 10 000 ms).

**Fragments (server → client).** Most WebSocket APIs report a message only once it is complete, so
a client could not tell a slow download of a large message from a dead connection (§7). A client
that sets `HELLO.fragments` therefore lets the server split large messages. Each fragment is one
WebSocket **binary** message:

```
offset   size   field
0        1      format       = 0x02: more fragments follow; 0x03: the last fragment
1        rest   data         the next piece of the encoded message
```

- The concatenated `data` of the fragments is exactly one encoded message (§3.1). Its first byte
  tells the form: `0x01` is the binary form, anything else is the text form (UTF-8 JSON). A
  fragment boundary may fall anywhere, also inside a UTF-8 character.
- The server MUST NOT send fragments unless `HELLO.fragments` was `true` on this WebSocket. It
  SHOULD then split every message larger than 16 KiB into fragments of 16 KiB of data.
- Fragments of different messages are never interleaved. `ACK`, `PING`, `PONG` and `CLOSE` MAY be
  sent between the fragments of a message.
- An incomplete message dies with its WebSocket: it is retransmitted as a whole after the resume.
- A message larger than `maxPayload` after reassembly is a protocol error.
- Clients never send fragments: the server sees the bytes of an incomplete message arriving.

### 3.3 HTTP transport

Lets a client exchange messages without a WebSocket: before the WebSocket is up (fast page
start), while it is reconnecting, or permanently if WebSockets are blocked (long polling).
**Servers MUST implement it; clients MAY.**

**Request.** `POST <path>?v=1` (same path as the WebSocket). The body is a **batch**: a list of
messages. The first message MUST be `HELLO` (§4.1); then any number of `EVENT`, `REQUEST`,
`REPLY`, `FAIL`, `VOLATILE`, `ACK` or `CLOSE` messages. `PING`/`PONG` are not used over HTTP.

**Batch encoding.**

- No binary data: `Content-Type: text/plain; charset=UTF-8`, body = JSON array of messages:
  `[[0,{...}],[3,5,"posts",{"page":1}],[3,6,"notifications",{}]]`.
  (`text/plain` keeps the request CORS-simple and allows `navigator.sendBeacon`.)
- Otherwise: `Content-Type: application/octet-stream`, body = sequence of records until the end:
  `kind (uint8: 0x00 text, 0x01 binary) | length (uint32 BE) | message bytes (§3.1)`.

**Body size.** Every message of a batch is at most `maxPayload` bytes (§9); the body also carries
`HELLO` and the framing. Servers MUST accept request bodies of up to `maxPayload + 65536` bytes
and answer `413` beyond that. A client keeps the messages of a batch, counted with 5 bytes of
framing each, within `maxPayload` bytes, except that a single message is always sent alone when it
does not fit with others; the remaining 64 KiB are for `HELLO`, so `HELLO.auth` sent over HTTP
SHOULD stay well below that. Before its first `WELCOME` a client does not know `maxPayload` and
SHOULD assume 1 MiB (larger messages wait for the `WELCOME`).

**Response.** HTTP `200`, same encoding rules. The first message is `WELCOME` (or `ERROR`),
followed by the server's reliable messages with `seq > HELLO.ack`, **contiguous and in
ascending order**, possibly including messages already sent over the WebSocket. If the server
truncates this list (size limit), it sets `WELCOME.more = true`. Volatile messages are not sent
over HTTP. If the session has been terminated with a `CLOSE` code (e.g. by the application while
a long poll was pending), the response ends with that `CLOSE` message. Non-`200` statuses mean
the request failed at the HTTP level; `400`, `403`, `405`, `413` and `503` are returned before
any message of the batch is processed.

**Failed resume.** When the response's `WELCOME` has `resumed: false` with a `reason` (the
session named by `HELLO` is gone and a new one was created), the server MUST NOT process the
messages of the batch: their seqs belong to the lost session. The client re-sequences and resends
them in the new session (§8.3). For the same reason the server MUST treat `HELLO.ack` as `0`, and it
MUST respond at once, ignoring `wait`, so that the client learns about the loss without delay.

**Closing batches.** A batch that contains `CLOSE` and whose `HELLO` resumes a session (no
`create`) never creates one: if the resume fails, the server MUST NOT create a new session (no
middlewares, no application events) and responds `204` with an empty body. A client leaving a
page may therefore send its closing batch (typically with `navigator.sendBeacon`) even when it is
not sure the session still exists, or in addition to a `CLOSE` sent over the WebSocket, which
browsers do not always deliver while a page is being unloaded. (With `create`, the server
completes the creation of the session first and then closes it, §5.3.)

**When the server responds.** `HELLO.wait` (ms, default `0`, the server MAY cap it; recommended
cap 30 000) is how long the server may hold the response. It responds as soon as one of:

1. the batch contained at least one `REQUEST`, and at least one of them has been accepted and
   answered (`REPLY` or `FAIL`). While others are unanswered the server SHOULD wait a little for
   them (recommended: 10 ms), but a slow request MUST NOT delay the answers of the others;
2. the batch contained no `REQUEST`, and there is at least one outbound reliable message with
   `seq > HELLO.ack` (with `wait = 0` this degenerates to "respond immediately");
3. `wait` has elapsed;
4. some messages of the batch were dropped because they did not fit in the window (see "Inbound
   ordering"): the client cannot send them again before it has the response.

The server SHOULD wait a few milliseconds after the condition becomes true to coalesce
messages. So: a batch with requests and `wait > 0` is an ordinary request/response round trip
(one RTT); a batch without requests and `wait > 0` is a **long poll**.

**A long poll next to other responses.** A long poll that is already held when another response of the
session is about to carry all outbound messages, or has just carried them, SHOULD NOT be answered with the
same messages at once: the client would download them twice. The server keeps holding it until the client
acknowledges them (the next `HELLO` does), but answers as soon as there is a newer message, when that
response could not be sent, or when no acknowledgement arrives for a while after it was sent (recommended:
1 s; the response may have been lost). So a client that has a long poll in flight and receives messages in
another response SHOULD acknowledge them soon (recommended: 300 ms) with a batch of only `HELLO` and
`wait = 0`, unless another request has carried the ack by then.

**Missing answers.** A response may arrive without the answers of some requests that the server has
accepted (`seq ≤ WELCOME.ack`). While there are such requests and no WebSocket is open, the client
SHOULD keep one long poll (`wait = pingInterval`, never 0) in flight to receive their answers as soon
as they are ready. If the client limits the number of concurrent requests, long polls SHOULD NOT count.

**Truncated responses.** After a response with `WELCOME.more` the client polls again for the rest. It
SHOULD have at most one poll in flight for this and for long polling together: every request with the same
`ack` is answered with the same messages, so parallel ones only download them several times.

**Inbound ordering.** Concurrent HTTP requests may arrive out of order. The server SHOULD hold
reliable messages with `seq > expected` received over HTTP and accept them once the gap is filled.
The window MUST be bounded both in messages and in bytes (recommended: 1000 messages, 3 request
bodies of the maximum size); messages beyond it are dropped without an error, since they are not
acknowledged and the client sends them again.

**Client retransmission.** After a response, every reliable message carried by that request
with `seq > WELCOME.ack` is considered not delivered and becomes eligible for retransmission.
On an HTTP failure (network error, non-`200`) all its reliable messages become eligible. The
client MUST NOT send the same message in two HTTP requests that are in flight at the same time.

**Timeouts.** A client MUST NOT abort a request only because it takes long while data is still
moving, or a large message would be resent forever on a slow connection. It limits the time without
progress instead: while the response body is arriving, the time since its last piece; before that,
`wait` plus a fixed timeout plus, unless the upload progress is known, an allowance for the size of
the request body (recommended: 1 s per 16 KiB).

**Session activity.** Every HTTP request keeps the session alive (§5.1). An HTTP request
never detaches a WebSocket.

### 3.4 Uploads

Messages are kept in memory and are limited to `maxPayload`. Files go separately: in parts, each an
ordinary HTTP request, so that a file of any size needs little memory on both sides, other messages are not
held up behind it, and a broken connection costs at most a piece of one part. Both sides MAY support uploads.

An upload belongs to the application, not to a session: it is identified by its own `id` and continues in
another session, after a restart of the server or of the client.

**Request.** `POST <path>?v=1&upload=1`, `Content-Type: application/octet-stream`:

```
offset   size   field
0        4      headLength   uint32 BE, at most 65536
4        N      head         UTF-8 JSON object
4+N      rest   data         the bytes of the file from head.offset on
```

| Field | Meaning |
|---|---|
| `sid`, `token` | The session of the client (§4.1). It MUST have received a `WELCOME` for it: uploads never create sessions. |
| `name` | Name of the upload handler, in the namespace of the session. |
| `id` | Generated by the client: at least 128 bits from a cryptographically secure RNG, 22–64 characters of base64url. It is a secret: who knows it can continue the upload. |
| `size` | Size of the whole file in bytes. The same in all requests of an upload. |
| `meta` | Arbitrary JSON for the application. The server uses the one of the request that starts the upload. Optional. |
| `offset` | Position of `data` in the file. Without it the request carries no data and only asks for the state. |
| `wait` | How long the server may hold the response while the application processes the complete file, ms (as in §3.3). |
| `cancel` | `true`: the upload is not needed anymore, the server deletes it. |

**Response.** HTTP `200` with a JSON object. The other statuses are those of §3.3; an intermediary may
answer `413` to a part that is too large for it.

| Response | Meaning |
|---|---|
| `{"offset": n}` | The server has the first `n` bytes. The client goes on from there, also when it has sent more. |
| `{"offset": size, "wait": true}` | It has the whole file, and the application is still processing it: ask again. |
| `{"result": value}` | Done, with the result of the application (`null` if there is none). |
| `{"error": {failure}}` | Refused or failed for good, `failure` as in §4.5. |
| `{"retry": "session"}` | There is no such session (yet, or anymore): ask again when it is established. |
| `{"retry": "busy"}` | Too many parts of this session at a time: ask again later. |

Rules:

- The server MUST keep the received prefix of a part whose request was interrupted. The parts of an upload go one
  after another. After a request that failed the client does not know the state, so it asks (a request without
  `offset`) before it sends data again. An upload with a new `id` starts at offset `0` without asking.
- A request for an upload whose previous request is still open replaces it: that one is the remainder of a
  dead connection. The server MUST NOT write the data of both.
- `offset` different from what the server has: the data is ignored and the response tells the right one.
- The server MUST remember the outcome (`result` or `error`) for a while, since the response with it can be
  lost, and MUST NOT pass the file to the application a second time for that. It deletes unfinished uploads
  after some time (implementation default: 48 h).
- The size of the parts is up to the client. Recommended: what takes about 2 s at the measured speed, between
  128 KiB and 8 MiB; half of the previous one after a failure or a `413`.
- The client limits the time of a request, or a dead connection would never be noticed; the limit has to leave
  room for a slow one (recommended: 10 s + 1 s per 16 KiB, but not more than 10 s + 10 times what the part should
  take at the measured speed; plus `wait`).
- Servers SHOULD bind an upload to its user, and refuse to continue it for another one.

## 4. Messages

| Type | Name | Direction | Layout | Reliable |
|---:|---|---|---|---|
| 0 | `HELLO` | C → S | `[0, {hello}]` | – |
| 1 | `WELCOME` | S → C | `[1, {welcome}]` | – |
| 2 | `EVENT` | both | `[2, seq, name, ...args]` | yes |
| 3 | `REQUEST` | both | `[3, seq, name, ...args]` | yes |
| 4 | `REPLY` | both | `[4, seq, reqSeq, ...args]` | yes |
| 5 | `VOLATILE` | both | `[5, name, ...args]` | no |
| 6 | `ACK` | both | `[6, ack]` | – |
| 7 | `PING` | both (WebSocket) | `[7, ack]` | – |
| 8 | `PONG` | both (WebSocket) | `[8, ack]` | – |
| 9 | `CLOSE` | both | `[9, code, reason]` | – |
| 10 | `ERROR` | S → C | `[10, {error}]` | – |
| 11 | `FAIL` | both | `[11, seq, reqSeq, {failure}]` | yes |

`name` is a non-empty string. `args` are arbitrary JSON values (plus binary placeholders).
Unknown message types are a protocol error.

### 4.1 HELLO (0), client → server

Starts every WebSocket transport and every HTTP request.

```json
[0, {"ns": "/", "auth": {"token": "..."}, "sid": "Yp3...", "token": "k9Q...", "ack": 41}]
```

| Field | Meaning |
|---|---|
| `ns` | Namespace, default `"/"`. A session belongs to exactly one namespace. |
| `auth` | Arbitrary JSON value for application authentication (middleware). Optional. A client that uses it SHOULD send it in every `HELLO`, on both transports, also when resuming: if the resume fails, the server creates a new session and authenticates it with this value. Closing batches (§3.3) do not need it. |
| `sid`, `token` | The session to resume, or — with `create` — the session to create. |
| `create` | `true`: the client generated `sid`/`token` itself (§5.3) and asks the server to create the session if it does not exist yet. |
| `ack` | Last seq the client accepted from the server in this session (`0` if none). |
| `wait` | HTTP only, see §3.3. |
| `fragments` | WebSocket only. `true`: the client understands fragments (§3.2). Optional. |

Without `sid` the server creates a session with server-generated `sid`/`token` (simplest mode
for WebSocket-only clients).

### 4.2 WELCOME (1), server → client

```json
[1, {"sid": "Yp3...", "token": "k9Q...", "id": "b7Xw...", "resumed": true, "ack": 17,
     "pingInterval": 25000, "pingTimeout": 20000, "sessionTimeout": 120000,
     "maxPayload": 1048576}]
```

| Field | Meaning |
|---|---|
| `sid` | Session id, used only to resume the session. |
| `token` | Secret token. Constant for the life of the session. |
| `id` | Public id of the session: what applications see as `socket.id` on both sides and use to address the client. **Always generated by the server** (at least 128 random bits), never taken from or derived from `sid`; constant for the life of the session. |
| `resumed` | `true`: the session already existed and was attached. `false`: the session was just created. |
| `reason` | Present only when the client asked to resume (`sid` without `create`) and the server created a new session instead: `"unknown"`, `"expired"`, `"overflow"`, `"mismatch"` (namespace/token/ack), `"rejected"` (by the application). |
| `ack` | Last seq the server accepted from the client in this session (`0` for a new session). |
| `pingInterval`, `pingTimeout` | Heartbeat parameters, ms (§7). |
| `sessionTimeout` | How long the server keeps a session without any transport activity, ms. |
| `maxPayload` | Maximum size of one encoded message in bytes. Applies to both directions. HTTP request bodies may exceed it by up to 65 536 bytes (§3.3). |
| `more` | HTTP only: the response was truncated, poll again. |

After `WELCOME` on a WebSocket, each side **retransmits**, in order, all buffered reliable
messages with `seq > peer's ack` (the server uses `HELLO.ack`, the client uses `WELCOME.ack`),
then continues normally. Buffered messages with `seq ≤ peer's ack` are dropped.

If the client asked to resume and got `resumed: false`, see §8.3.

### 4.3 ERROR (10), server → client

The server refuses the client (e.g. authentication middleware failed). Over WebSocket the server
closes the transport with code `4403` after sending it.

```json
[10, {"message": "not authorized", "data": {"code": 401}}]
[10, {"message": "database is not available", "retryAfter": 1000}]
```

| Field | Meaning |
|---|---|
| `message` | Human-readable text. |
| `data` | Arbitrary JSON, application-defined. Optional. |
| `retryAfter` | Optional number ≥ 0, ms. Present: the refusal is **temporary**. |

- Without `retryAfter` the refusal is final: the client MUST NOT reconnect automatically, the
  application decides.
- With `retryAfter` the client keeps its session ids and its outbound buffer and SHOULD try again by
  itself, after `retryAfter` ms **plus** the usual backoff (§8.1). It MUST NOT try earlier over the same
  transport, also when a shorter delay was already running or on a liveness event (§7). The random part of
  the backoff matters: clients refused together (a database is down) must not come back together.
- An `ERROR` answering an HTTP batch means that no message of the batch was processed: they do not
  count as transmitted (§8.3), unless they were sent over a WebSocket meanwhile.
- An `ERROR` answering a `HELLO` without `create` also means that the session no longer exists. A client
  that is connected by long polling MUST report the disconnection at once, not after `retryAfter`.
- Transports are refused one by one, so another one may have been accepted meanwhile. Once a client
  has a `WELCOME` over any transport, a `retryAfter` received before it, or for a `HELLO` sent before it, no
  longer applies: a delay already running for either transport ends.
- For the same reason a final refusal is out of date if a `WELCOME` for the same session arrived over the
  other transport, or in another HTTP response, after the refused `HELLO` was sent: the client keeps the
  session and tries that transport again.
- The server SHOULD limit the time a middleware may take and refuse the client with a temporary `ERROR`
  then: other `HELLO`s with the same `sid` wait for the first one (§5.3).

### 4.4 EVENT (2)

`[2, seq, name, ...args]` — fire-and-forget event, delivered exactly once. It is never answered, also
when the receiver passes it to the same handler as a `REQUEST` of that name: a failure that would be
sent as `FAIL APP` is dropped then.

### 4.5 REQUEST (3) and REPLY (4)

`[3, seq, name, ...args]` — an event for which the sender expects a reply (socket.io
"acknowledgement" callback). The request is identified by its `seq`.

`[4, seq, reqSeq, ...args]` — the reply. `reqSeq` is the `seq` of the `REQUEST` it answers.
`REPLY` is itself a reliable message with its own `seq`.

`[11, seq, reqSeq, {failure}]` — the request failed. Also a reliable message.

```json
[11, 8, 5, {"code": "NO_HANDLER", "message": "no handler for \"postz\""}]
[11, 9, 6, {"code": "APP", "message": "Post not found", "data": {"postid": 42}}]
```

| Field | Meaning |
|---|---|
| `code` | `"NO_HANDLER"` — the receiver has no handler for this request name; `"APP"` — the handler failed (threw / rejected); `"INTERNAL"` — the handler failed with an error not meant to be exposed (no details). Other values are reserved. |
| `message` | Human-readable text. Optional for `INTERNAL`. |
| `data` | Arbitrary JSON, application-defined. Optional. |

- Exactly one `REPLY` **or** `FAIL` per `REQUEST`; implementations MUST ignore any further
  attempt to answer it.
- A receiver that has no handler for a `REQUEST` MUST answer with `FAIL` `NO_HANDLER` instead of
  staying silent, so the requester fails fast instead of waiting for its timeout.
- An answer for an unknown or already timed-out request is silently dropped by the receiver.
- An answer belongs to the session in which the request was received. If that session has ended
  before the handler finished, the answer MUST be dropped and never sent in a later session, where
  the same `reqSeq` names a different request.
- Request timeouts are local to the requester and are not signalled on the wire.

### 4.6 VOLATILE (5)

`[5, name, ...args]` — not sequenced, not buffered, never retransmitted. The sender MAY drop
it when no WebSocket is attached or it is congested. Volatile messages cannot have replies.

### 4.7 ACK (6)

`[6, ack]` — cumulative acknowledgement, see §6.3. Also sent, possibly with an unchanged `ack`, to
show that a large message is still arriving (§7).

### 4.8 PING (7) / PONG (8)

`[7, ack]`, `[8, ack]` — WebSocket heartbeat and liveness probe; both carry the sender's
current cumulative ack and therefore also act as `ACK`. Either side MAY send `PING` at any
time; the receiver MUST answer with `PONG` as soon as possible.

### 4.9 CLOSE (9)

`[9, code, reason]` — **terminates the session** (not just a transport). Over WebSocket the
sender then closes it with code `1000`. Both sides discard the session; the client MUST NOT try
to resume it.

| code | Meaning | Client reconnects automatically? |
|---:|---|---|
| 0 | Normal: the application called `disconnect()` | no |
| 1 | Server shutting down | yes, new session, with backoff |
| 2 | Protocol error | yes, new session, with backoff |
| 3 | Policy violation (payload too large, buffer overflow, ...) | yes, new session, with backoff |

`reason` is a human-readable string.

### 4.10 WebSocket close codes

Closing the WebSocket **without** a preceding `CLOSE` message ends only the transport; the
session stays resumable.

| WS code | Meaning |
|---:|---|
| 1000 | Normal closure (after `CLOSE`) |
| 1001 | Going away (page navigation, server restart without `CLOSE`) |
| 4000 | Heartbeat timeout |
| 4001 | Transport replaced: the session was resumed on a newer WebSocket |
| 4002 | Transport-level protocol violation (e.g. sequence gap); session preserved, resume repairs it |
| 4403 | Connection refused (after `ERROR`) |

## 5. Session lifecycle

### 5.1 Server

```
         HELLO (create)            WebSocket lost / no HTTP activity
   ──────────────────────► ACTIVE ◄──────────────────────────────────► IDLE
                              │      WebSocket attached / HTTP request    │
                              │                                           │ sessionTimeout elapsed,
                              │ CLOSE, overflow                           │ overflow, CLOSE by app
                              ▼                                           │
                           CLOSED ◄───────────────────────────────────────┘
```

- **ACTIVE**: a WebSocket is attached, or an HTTP request is in progress or finished less than
  `pingInterval + pingTimeout` ago.
- **IDLE**: no transport activity. The session expires `sessionTimeout` ms after the last
  activity.
- In both states the application can emit to the session (directly or by room broadcast):
  messages are appended to the outbound buffer and delivered when a transport is available.

On `HELLO`:

1. **No `sid`** → create a session with server-generated `sid`/`token` (`resumed: false`).
2. **`sid` with `create`, sid unknown** → create the session with the client's `sid`/`token`
   (`resumed: false`). The server MUST validate the format (§5.3). If creating is asynchronous
   (middlewares), other `HELLO`s with this `sid` MUST wait for it; if it fails, they are processed
   one at a time, so that there is never more than one session with the same `sid`.
3. **`sid` known** → compare `token` in constant time and compare `ns`; check that `HELLO.ack`
   is `≤` the highest seq the server has sent. Any mismatch → create a new session with
   server-generated `sid`/`token`, `reason: "mismatch"`. Otherwise attach (`resumed: true`).
4. **`sid` without `create`, unknown** → new session with server-generated `sid`/`token`,
   `reason: "unknown"` (or `"expired"`/`"overflow"` if the server remembers why it was closed).
5. On a WebSocket: if another WebSocket is still attached (half-open TCP, typical on mobile),
   close the old one with WS code `4001`. Then send `WELCOME` and retransmit (§4.2).

The application-level "connection" happens once per session, when it is created — not on every
transport.

### 5.2 Client

```
 IDLE ──connect()──► CONNECTING ──WELCOME──► OPEN ──WebSocket lost──► RECONNECTING
                        │   ▲                  │                          │
                        │   └──────────────────┼──────── backoff ─────────┘
                        ▼                      ▼
                     ERROR → IDLE        CLOSE / disconnect() → IDLE
```

The client keeps `sid`, `token`, its last accepted seq and its outbound buffer across
reconnects, and always tries to resume while it has a session. HTTP requests (§8.4) can be made
in any state except IDLE.

### 5.3 Client-generated session ids

A client that may open several HTTP requests and a WebSocket at once before any `WELCOME`
SHOULD generate `sid` and `token` itself and send `create: true` until it has received the
first `WELCOME` for that `sid`. All those first requests then land in the same session, whichever
arrives first creates it. After the first `WELCOME` the client stops sending `create`.

- `sid` and `token`: each at least 128 bits from a cryptographically secure RNG, encoded as
  base64url without padding, 22–64 characters. The server MUST reject other formats (`ERROR`).
- A client-generated `sid` is untrusted input. The server MUST use it only to look up the session,
  and MUST NOT expose it to the application as the identity of the client or as a room name: a
  client could choose the name of an existing room or the former id of somebody else. That is what
  the server-generated `WELCOME.id` is for.
- On a `mismatch` the client adopts the server-generated `sid`/`token` from `WELCOME`.

## 6. Reliable delivery

### 6.1 Sending

1. Assign `seq = ++lastSentSeq`.
2. Append `(seq, encoded message)` to the outbound buffer.
3. Send it over the WebSocket if one is open, otherwise over HTTP if the client uses it
   (§8.4); otherwise it waits in the buffer.

A message is removed from the outbound buffer only when the peer acknowledges it. A successful
`WebSocket.send()` or a sent HTTP request means nothing.

### 6.2 Receiving

Let `expected = lastAcceptedSeq + 1`.

- `seq == expected` → accept (dispatch to the application), `lastAcceptedSeq = seq`, schedule an
  ACK. Then accept any held messages that became contiguous.
- `seq < expected` → duplicate: drop it, schedule an ACK.
- `seq > expected` → gap.
  - Over **WebSocket**: transport-level protocol violation. Close the WebSocket with code
    `4002`; the session survives and the next resume retransmits the missing messages.
  - Over **HTTP** (server only): hold the message (§3.3).

Clients never see gaps: the server always sends contiguous ranges.

### 6.3 Acknowledgements

- Over WebSocket the receiver SHOULD send `ACK` no later than **200 ms** after accepting a
  reliable message, and immediately once **64** accepted messages are unacknowledged. These
  values are recommendations, not negotiated.
- `PING`, `PONG` and `HELLO` carry the current ack too; `WELCOME.ack` acknowledges the client's
  messages.
- On receiving `ack = n`, the sender drops all buffered messages with `seq ≤ n`.
- `n` greater than the highest sent seq is a protocol error (`CLOSE` code 2).
- `n` smaller than a previously received ack is ignored.

### 6.4 Retransmission

- After `WELCOME` on a WebSocket (§4.2).
- Over HTTP according to §3.3.
- When a client switches from HTTP to a newly opened WebSocket, the post-`WELCOME`
  retransmission covers messages still in flight over HTTP; resulting duplicates are dropped.

There are no retransmission timers within an open WebSocket: TCP already guarantees delivery and
order there.

### 6.5 Ordering

Reliable messages are accepted strictly in `seq` order, regardless of which transports carried
them. Volatile messages are dispatched on arrival and are not ordered with respect to reliable
messages across transports.

### 6.6 Buffer limits

- **Server**: per-session outbound buffer limit (implementation defaults: 10 000 messages and
  `max(16 MiB, 4 · maxPayload)`, so that several large messages in a row fit). When exceeded the
  session can no longer guarantee delivery and is
  terminated: `CLOSE` code 3 if a WebSocket is attached, otherwise the session is dropped and the
  next resume gets `reason: "overflow"`. If it happens while the session is still being created
  (middlewares), the client is refused with a temporary `ERROR` (§4.3).
- **Client**: when its outbound buffer is full (defaults: 10 000 messages, 64 MiB), new emits fail
  locally with an error; the session is not affected.

## 7. Heartbeat and liveness (WebSocket)

- While a WebSocket is attached, the server sends `PING` every `pingInterval` ms.
- Each side considers the WebSocket dead when **nothing at all** has been received on it for
  `pingInterval + pingTimeout` ms. The server then closes it with code `4000`; the client closes
  it and starts reconnecting.
- **Large messages.** On a slow connection a single message can take longer than that, and everything
  behind it, `PONG` included, waits. Being slow is not being dead, so:
  - the server MUST count every received byte, not only complete messages;
  - the client counts every fragment (§3.2), and received bytes if its WebSocket API shows them;
  - while an incomplete message keeps arriving, its receiver MUST send an `ACK` at least every
    `min(1000, (pingInterval + pingTimeout) / 4)` ms, even if the ack value has not changed. It is
    sent when data arrives, never by a timer alone: silence means that nothing arrives.
- **Liveness probe (client).** When the client has reason to believe the WebSocket may be dead —
  the page becomes visible, `online` event, network change, app returns to the foreground,
  `pageshow` from bfcache, the computer wakes from sleep — it sends `PING`; if nothing is
  received within `probeTimeout` (recommended 3 000 ms, not less than 2 000 ms because of the `ACK` interval above) it treats the WebSocket as dead and
  reconnects **immediately**, without backoff. Meanwhile new messages MAY go over HTTP (§8.4).
- WebSocket-level ping/pong frames MAY be used additionally by the server; peers answer them as
  required by RFC 6455. The protocol does not rely on them.

## 8. Client behaviour

### 8.1 Backoff

`delay = min(maxDelay, baseDelay · 2^attempt) · random(1 − jitter, 1]`. Recommended defaults:
`baseDelay = 1000`, `maxDelay = 5000`, `jitter = 0.5`. The attempt counter is reset after a
successful `WELCOME`; the next attempt is made immediately on a liveness event (§7), unless the delay
comes from `ERROR.retryAfter` (§4.3).

### 8.2 Leaving the page

When the page is unloaded for good (`pagehide` with `persisted == false`), a browser client
SHOULD send `CLOSE` code 0 so the server frees the session immediately instead of after
`sessionTimeout`: over the WebSocket if it is open, **and** with `navigator.sendBeacon` as an HTTP
batch `[HELLO, CLOSE]` (browsers do not reliably deliver WebSocket frames sent during unload;
a closing batch for a session that is already gone is harmless, §3.3). When the page goes to bfcache (`persisted == true`) it SHOULD only close the
WebSocket and resume on `pageshow`.

**Sleeping.** A client that nobody looks at (a phone app in the background) SHOULD NOT keep a connection
only to answer heartbeats: each of them turns the radio on. It may close the WebSocket without `CLOSE`, as
for bfcache, once nothing is waiting for delivery or for an answer, and resume the session later. What it
has to send meanwhile goes in single HTTP batches (§3.3), without long polls. The server needs nothing new
for this: the session is idle and expires after `sessionTimeout`.

### 8.3 Session lost

The session is lost when a `WELCOME` names a **different `sid`** than the one the client already
has a `WELCOME` for. A `WELCOME` with the same `sid` and `resumed: false` is not a loss: it is the
response of the request that created the session, which can arrive after another transport (or a
concurrent HTTP request) has already attached to it.

The server state of the old session (rooms, data, unacknowledged messages) is gone. The client:

1. Fails every pending request of the old session with a "session lost" error.
2. Messages that were **never transmitted** in the old session are re-sequenced from `seq = 1` and
   sent in the new session — this cannot produce duplicates.
3. Messages that were **transmitted but not acknowledged** may or may not have been accepted by
   the server. They are dropped by default (at-most-once for this edge case); implementations
   SHOULD let the application inspect them or opt into resending them (at-least-once).
   A message counts as transmitted once it was sent over a WebSocket after `WELCOME` or carried by
   an HTTP request — except when that request was rejected with one of the statuses that precede
   processing (§3.3) or with `ERROR` (§4.3), or failed at the network level so quickly that it most
   likely never reached the server (implementation-defined threshold, recommended 1 s). The exception is
   about that HTTP request only: a message that was also sent over a WebSocket while the request was in
   flight stays transmitted.
4. Reports the new session to the application (`connect` with `recovered = false`) so it can
   re-synchronise its state (e.g. log in again, re-join rooms). This includes a loss discovered
   while the client was connected (long polling): it is reported as a disconnection followed by a
   new connection. Long polling then continues in the new session.

### 8.4 Choosing a transport (non-normative, for clients that implement HTTP)

- **WebSocket open** → everything goes over it.
- **WebSocket not open** (starting, reconnecting, probing) → reliable messages are sent at once in
  an HTTP batch (`wait` ≈ 10 000 so replies come back in the same response). Messages emitted in
  the same tick are batched together.
- **WebSocket repeatedly fails** (e.g. 3 attempts, or blocked by a proxy) **or is not open after a few
  seconds** (e.g. 5 s: some networks swallow the handshake without an error) → in addition keep one
  long poll (batch with no requests, `wait = pingInterval`) in flight to receive pushes, and keep
  retrying the WebSocket with backoff in the background.
- When the WebSocket opens, a long poll still in flight is useless: abort it.
- Server pushes during a short WebSocket outage are not lost: they stay in the session buffer and
  arrive in any HTTP response or after the WebSocket resumes.

## 9. Limits and errors

- A message larger than `maxPayload` MUST NOT be sent: implementations MUST report the error to the
  application at emit time. A received oversized message → `CLOSE` code 3 (resending it on resume
  would loop forever); over HTTP the server answers `413` to a body over the limit of §3.3.
- Malformed JSON, unknown type, wrong field types, bad placeholders → `CLOSE` code 2 (over HTTP:
  `400`).

## 10. Security

- `token` MUST contain at least 128 bits from a cryptographically secure RNG and MUST be compared in
  constant time. Use `wss://`/`https://` in production: the token is a bearer secret.
- `sid` is not secret, but it may be chosen by the client: see §5.3 for what it must not be used for.
- Servers SHOULD check the `Origin` header for browser clients (configurable) on both transports.
- Servers MAY re-run authentication on every attach using the fresh `HELLO.auth`
  (`reason: "rejected"` when it fails).

## 11. Examples

### 11.1 Resume over WebSocket

```
C→S  [0,{"sid":"s1","token":"t1","create":true,"ack":0,"auth":{"user":"bob"}}]
S→C  [1,{"sid":"s1","token":"t1","id":"p1","resumed":false,"ack":0,"pingInterval":25000,
         "pingTimeout":20000,"sessionTimeout":120000,"maxPayload":1048576}]
C→S  [3,1,"room:join","lobby"]                 client request, seq 1
S→C  [4,1,1,{"ok":true}]                       reply to request 1, server seq 1
S→C  [2,2,"chat","hello"]                      server seq 2
C→S  [6,1]                                     client acks server seq ≤ 1
         ... the phone goes to sleep, TCP dies silently;
         server seq 3 is written to the dead socket ...
S→C  [2,3,"chat","are you there?"]            (lost)
         ... phone wakes up, page visible → probe fails → reconnect ...
C→S  [0,{"sid":"s1","token":"t1","ack":2,"auth":{"user":"bob"}}]
S→C  [1,{"sid":"s1","token":"t1","id":"p1","resumed":true,"ack":1, ...}]
S→C  [2,3,"chat","are you there?"]            retransmitted (seq 2 was acked by HELLO.ack)
C→S  [6,3]                                     client acks server seq ≤ 3
```

### 11.2 Page start: requests over HTTP while the WebSocket connects

```
POST /dxsocket?v=1
  [[0,{"sid":"s1","token":"t1","create":true,"ack":0,"wait":10000}],
   [3,1,"talkvio",{"client":"web"}],
   [3,2,"posts",{"page":1}]]
                                   ← in parallel the WebSocket opens and sends
                                     [0,{"sid":"s1","token":"t1","create":true,"ack":0}]
200
  [[1,{"sid":"s1","token":"t1","id":"p1","resumed":false,"ack":2, ...}],
   [2,1,"talkvio",{}],
   [4,2,1,{"success":true}],
   [4,3,2,{"success":true,"posts":[...]}]]
                                   ← WebSocket gets WELCOME {resumed:true, ack:2}; the server
                                     retransmits seq 1..3 over it (HELLO.ack was 0), the client
                                     drops them as duplicates, from now on only the WebSocket
                                     is used
```

## 12. Implementation notes

- **Broadcast encoding.** The per-recipient part of `EVENT` is the prefix `[2,<seq>,`; the tail
  `"name",args...]` is identical for all recipients and SHOULD be serialized once. The same holds
  for the binary form (format byte, `jsonLength` and the prefix differ; JSON tail and attachments
  are shared).
- **Integers.** Use 64-bit signed integers for `seq`/`ack` in C++ and Java; values never exceed
  `2^53-1`, so JSON numbers are exact in JavaScript.
- **Strings.** JSON MUST be valid UTF-8; event names are compared byte-wise.
- **Minimal client.** A WebSocket-only client (no HTTP transport, server-generated sid) needs:
  HELLO/WELCOME, the reliable send buffer with retransmission after WELCOME, the receive counter
  with duplicate dropping, ACK, PING/PONG, CLOSE, `FAIL NO_HANDLER` for requests it does not
  handle, and reconnection with backoff. Fragments are optional, but without them a message that
  takes longer than `pingInterval + pingTimeout` to download can never be received, unless the
  WebSocket library reports partial messages (then the `ACK` rule of §7 is enough).
- **Conformance.** Test vectors (encoded messages, binary layouts, resume scenarios) will live in
  `test/vectors/` and are shared by all implementations.

## 13. Reserved for future versions

- Multiplexing several namespaces on one WebSocket.
- Binary formats other than `0x01` (e.g. MessagePack/CBOR) — selected by the format byte.
- Streaming HTTP responses (SSE-like) as a lower-latency alternative to long polling.
- Broadcast with aggregated replies.
- `CANCEL` of an in-flight request (server-side abort of a stale RPC).
- Shared session storage for clusters (resume on any node).
