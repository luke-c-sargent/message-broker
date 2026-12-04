# Message broker: wire and architecture specification

Status: **draft 0.5, provisional.** Parameters marked *provisional* are defaults to be confirmed (section 12).
This document is language-neutral. It says what the parts must do, not how a language does it. Section 2 defines the words it uses.

## 1. Purpose and rules

A set of nodes that cannot accept inbound connections must exchange messages. A **broker** that every node can reach carries the messages.

Rules that hold for the whole design:

1. **Outbound only.** Every connection is started by a launcher or a node toward the broker. The broker never starts a connection to anyone.
2. **One HTTP API.** All communication with a broker is HTTP. Whoever runs the broker chooses the store behind it.
3. **Protocol-agnostic broker.** It moves opaque frames from one node address to another. It does not read payloads, and it does not know which application protocol or role a node has.
4. **Protocol work lives in adapters.** An adapter turns one application protocol (Flower, FLARE, others) into channels. The adapters decide who plays which role. They also enforce policy: for example an allowlist of calls, and which senders to accept. Nodes are untrusted.

## 2. Terms

This glossary is the authority for the words in this specification.

| Term | Meaning |
|---|---|
| **Broker** | A long-running service that carries frames between the nodes of a session, over an HTTP API. It enforces credentials, limits and the lease, keeps its queues in a store, and never starts a connection. |
| **Store** | The pluggable storage behind a broker: named queues. The default is in memory. |
| **Session** | One use of a broker by a group of nodes, from registration to teardown. A namespace with its own lease, credentials and queues. |
| **Launcher** | A role, not a program. It registers a session, mints node credentials, produces each node's connection string, renews the lease and ends the session. It may share a process with a node. |
| **Orchestrator** | Whatever starts the launcher and the node processes and delivers the connection strings to them (a workflow system, a job scheduler, a shell script). Outside this project. |
| **Node** | One participant in a session: on one machine, an application process, its adapter and its endpoint. It has one address and one node credential. |
| **Address** | A node's name in a session, chosen by the launcher and unique in that session, for example `hub` or `c0`. A name, not the node. |
| **Credential** | A secret sent as a bearer token. Three kinds (section 4.3): the **master secret** registers sessions, the **admin credential** is the launcher's for one session, and a **node credential** is one node's. |
| **Connection string** | What a node is given to join: its node credential, the broker's location and the session id. |
| **Application** | The system whose traffic is carried (Flower, FLARE). An **application process** is one of its programs (a Flower SuperLink or SuperNode, a FLARE server or client). The application keeps its own role names. This specification uses "client" and "server" for nothing else. |
| **Adapter** | Code on the same machine as one application process. It speaks the application's protocol to it locally, turns its traffic into messages and enforces policy (allowlists, accepted senders). |
| **Hub** | The node whose application process every other node's application process talks to (the Flower SuperLink, the FLARE server). Its adapter is the hub adapter. By convention its address is `hub`. "The hub" is the node, and `hub` is its address. |
| **Spoke** | Any node other than the hub. Hub and spoke apply only to an application with one such central process. |
| **Frame** | The unit the broker carries: a header and a payload (section 5). |
| **Message** | What an adapter hands its endpoint, such as one Flower request or reply. It is cut into frames and put together again by the receiving endpoint. A stream channel carries bytes, not messages. |
| **Channel** | One conversation between two nodes: RPC (one request, one reply) or stream (ordered bytes both ways). |
| **Endpoint** | The part of a node that speaks the frame protocol: it opens and answers channels, cuts messages into frames, and acknowledges, orders and de-duplicates received frames. It keeps several `recv` calls open, and each loop is a **poller**. |
| **Lane** | One of an address's two queues: small frames (heartbeats, control calls) and bulk frames (section 7.4). |
| **Lease** | How long a session may go without a **lease renewal** (the launcher's `renew` call). Registration counts as the first. When it runs out, the session ends. |
| **Session TTL** | A hard limit on a session's life, counted from registration. |
| **Frame TTL** | How long a frame may wait in a queue before the broker drops it (`ttl` on `send`, at most `frame_ttl`). |
| **Heartbeat** | A small periodic message the application sends to show a node is alive (Flower's `send-node-heartbeat`, FLARE's PING). To the broker it is an ordinary small frame. Not the lease renewal. |
| **Presence** | Which nodes have joined (sent or received at least once), and when each was last seen. |

## 3. Topology

The broker has no topology. Any node can send to any other address in the same session. A node can read only its own address. An adapter makes a hub-and-spoke exchange, a pipeline or anything else by choosing whom it sends to and whose frames it accepts.

```
node c1 ──┐                        ┌── node hub
node c2 ──┼──►  broker (session) ◄─┤
node c3 ──┘                        └── launcher (admin)
   all arrows are connections started toward the broker
```

An adapter MUST ignore (drop) a frame whose `src` it does not expect. Example: the adapter of a spoke sends only to `hub` and accepts frames only from `hub`.

## 4. Session lifecycle and credentials

### 4.1 Lifecycle

1. The launcher calls `register` with the **master secret**. The broker creates a session and returns the `session_id` and an **admin credential**.
2. The launcher calls `mint` with the admin credential and a list of addresses. The broker returns one **node credential** per address. A session holds at most `max_nodes` nodes (*provisional*: 64). `mint` may be called again to add nodes (late joiners, replacements). It is all or nothing: `bad_frame` for an invalid or duplicate address, or if it would pass `max_nodes`. An address that has not joined (section 9.2) is minted again with a new credential and the old one stops working, so a launcher can repeat a `mint` whose response was lost. An address that has joined gives `conflict`.
3. The launcher gives each node a connection string that carries its own credential. How the string reaches a process is the orchestrator's job (an environment variable, a job parameter, a file). Each adapter is also told its own address and its peers' addresses by the orchestrator.
4. Nodes exchange frames. The launcher renews the lease with the `renew` operation.
5. The session ends when any of these happens: `revoke` is called; the lease lapses; the session TTL is reached. When a session ends, the broker deletes its credentials and queues, and pending `recv` calls return `session_gone`. Endpoints treat `session_gone` as closing all their channels.

`revoke` is idempotent. After the session is gone, an expired, revoked and never-existing session all look the same to a caller.

An address is 1 to 64 characters from `A-Z a-z 0-9 _ -`. This keeps addresses safe in URLs and in store keys.

### 4.2 Lease and session TTL

- **Lease:** the session lives `lease` seconds after the last lease renewal, or after registration if there is none. `lease = 0` turns the lease off.
- **Session TTL:** `session_ttl` seconds from registration. Lease renewals do not extend it.
- Only the admin credential may call `renew`.
- The lease detects that the launcher is gone (a killed task) and stops the session from leaking. Ending the session for a lost node is the launcher's policy (section 9.2, presence).

### 4.3 Credential kinds and permissions

| Credential | Held by | Allowed |
|---|---|---|
| **Master secret** | Whoever runs the broker, and the launchers it trusts | `register` only. |
| **Admin credential** | Launcher only | `mint`, `revoke`, `renew`, `presence`, `stats`, `alive`, `info`. |
| **Node credential** | One node | `alive`, `info`, `ack`; `send` to any address in its session; `recv` from its own address only. |

The broker enforces these rules for node credentials:

1. **Own address only.** A node can read only its own address.
2. **Unforgeable sender.** The broker stamps the true sender address (`src`) on every frame. A node cannot choose it.
3. **Session only.** A node can reach only addresses of its own session.
4. **No admin.** A node cannot call any admin operation.

### 4.4 Credential form

- A credential is opaque, at least 128 bits of entropy, and sent as a bearer token. It goes in the `Authorization: Bearer <credential>` header. It never goes in a URL path or query that a proxy logs.
- A **connection string** carries what a node needs: `<scheme>://<credential>@<host>[:port]/<session_id>`. The scheme is `http` or `https`. The userinfo part is the credential. A process MUST strip it from the URL before it logs or connects, and send it as the bearer credential. A process reads its connection string from the `BROKER_URL` environment variable unless the caller passes one explicitly.
- Logs never contain a full credential. A short prefix is allowed.

## 5. Frame

A frame is a byte string. It has three parts in this order:

```
+------------------+---------------------+----------------+
| header length    | header              | payload        |
| 4 bytes, unsigned| UTF-8 JSON object   | 0..N raw bytes |
| big-endian       | (header length bytes)|               |
+------------------+---------------------+----------------+
```

The broker treats the whole frame as opaque, except that it enforces the size limit and may parse the header to log.

### 5.1 Header fields

| Field | Type | Required | Meaning |
|---|---|---|---|
| `v` | integer | yes | Frame format version. This specification defines `1`. A receiver that does not know a version drops the frame. |
| `ch` | string | yes | Channel id. The opener creates it. It is unique among that opener's channels in this session and is never reused. |
| `seq` | integer | yes | Sequence number of this frame in this channel and direction. It starts at 0 and rises by 1. |
| `kind` | string | yes | `open`, `data` or `close`. |
| `mode` | string | on `open` | `rpc` or `stream` (section 6). |
| `more` | boolean | no | `true` means the message continues in the next frame (chunking). Default `false`. Used in `rpc` mode. |
| `rsp` | boolean | no | `true` on every frame sent by the responder (the side that did not open the channel). Default `false`. It gives each frame a direction, so a channel's frames are told apart even if both nodes happen to use the same `ch`. |
| `status` | string | on `close` | `ok` or an error code (section 8). |
| `meta` | object of strings | no | Adapter data (for example the path and headers of a Flower call). The endpoint does not read it. |

The sender does not put its own address in the frame. The broker adds the sender address on delivery (the `src` value of `recv`). A receiver MUST trust `src` and MUST NOT trust any address a sender wrote in `meta`.

Unknown header fields MUST be ignored. That is how the frame format grows without a change of its version.

### 5.2 Size and chunking

A broker states `max_frame` (bytes, whole frame). A sender MUST NOT send a larger frame. A message bigger than the payload space is split into several frames of the same channel and direction. Each chunk has its own `seq`. All chunks except the last have `more: true`. The receiver joins them in `seq` order. A broker rejects a frame larger than `max_frame` with `too_large`.

## 6. Channels

A channel is a conversation between two nodes. The **opener** chooses `ch` and sends `open` to the other node (the **responder**). The channel is identified by the opener's address and `ch`. Each direction has its own `seq` counter. A node answers on a channel by sending to the `src` of the frames it received.

### 6.1 RPC mode (`mode: rpc`)

One request and one reply.

1. The opener sends `open` with the request payload (chunked if needed). Every frame of the request is sent with a `ttl` equal to the opener's deadline (at most `frame_ttl`, section 7.1). A request that waited longer than its deadline is therefore never delivered.
2. The responder sends `close` with the reply payload and `status` (`ok` or an error code).

The channel is over when the `close` frame is complete. The opener sets a deadline. If it passes, the opener gives up and treats the channel as closed with `timeout`. A late `close` frame for a closed channel is dropped.

### 6.2 Stream mode (`mode: stream`)

*Design only: not implemented.*

An ordered, two-way byte stream.

1. The opener sends `open` (it may carry a first payload).
2. Either side sends `data` frames. Each frame's payload is the next bytes of that direction's stream.
3. Either side sends `close` to end its use of the channel. After `close`, the channel is closed in both directions. `status` says why.

A stream channel is closed if the session ends or if a side reports `peer_gone`.

**Coalescing.** A stream adapter does not send one frame per read from its local socket. It collects bytes and sends a frame when it holds `max_frame` bytes of payload, or when `coalesce_delay` (*provisional*: 10 ms) has passed since the first pending byte. Otherwise a stream of small reads costs one request per read.

### 6.3 Ordering and duplicates

The broker does not promise order (section 7). The receiving endpoint therefore:

- tracks the next expected `seq` per `(src, ch, direction)`;
- **drops** a frame with a `seq` lower than expected (a duplicate);
- **holds** a frame with a higher `seq` until the missing frames arrive, up to `reorder_bytes` of held payload per channel; if that limit is passed, it closes the channel with `bad_frame`;
- delivers frames to the adapter strictly in `seq` order;
- **remembers closed channels.** When a channel closes, the receiver keeps its `(src, ch)` for `2 × frame_ttl` and drops every frame for it. Without this, a late copy of an `open` (see section 7.1) would look like a new channel and run the request again. The time is enough because an opener's deadline is at most `frame_ttl` and the broker drops any frame older than `frame_ttl`.

Out-of-order delivery is normal (pollers compete, section 7.2; a frame whose ack was lost returns only after `ack_timeout`, when many later frames may have arrived). So the hold limit is in bytes, not pollers: `reorder_bytes` (*provisional*: 64 MiB per channel).

## 7. Delivery

### 7.1 Broker guarantee: at least once, with acknowledgement

- `send` returns success only when the broker has accepted the frame into the destination queue. A `send` may carry a `ttl` in seconds. The default and the maximum is `frame_ttl` (*provisional*: 120 s). The broker drops a frame that is still queued when its `ttl` ends, and never delivers it. The broker uses its own clock only, so nodes need no shared clock.
- `recv` returns frames, each with a `delivery_id`. The poller calls `ack` as soon as the adapter holds the frame in its own memory. That is **receipt**, not the end of handling, and the ack is its own call, not part of the next `recv`. A frame that is not acknowledged within `ack_timeout` (*provisional*: 5 s) goes back to the queue and may be delivered again, to any poller of that address. A node that fails after the ack loses the frame (section 7.3).
- A sender unsure whether a `send` worked (a network error) sends the **same frame again, with the same `seq`**. The receiver acknowledges the copy and drops it (section 6.3).

### 7.2 Competing pollers

Several pollers may call `recv` at the same time on one address. The broker delivers each frame to exactly one of them at a time. Order across pollers is not defined. The endpoint restores order (section 6.3).

### 7.3 Faults and who handles them

The broker promises neither order nor exactly-once delivery.

| Fault | Handled by | How |
|---|---|---|
| Frames arrive out of order | endpoint | Holds and delivers in `seq` order (section 6.3). |
| A frame arrives twice (lost ack, sender retry) | endpoint | Drops it by `seq`, and remembers closed channels (section 6.3). |
| An ack is lost or late | broker | Redelivers after `ack_timeout` (section 7.1). |
| A node fails after the ack | application | The frame is lost. An RPC ends at the opener's deadline, and the application retries as a new channel. |
| The application retries a call | nobody | A new channel with a new `ch`, so the endpoint cannot tell it is a retry. Flower relies on the application's tolerance (section 11.1). |
| The broker restarts (default in-memory store) | orchestrator | All sessions are gone and callers see `session_gone`. The orchestrator starts the exchange again. |

### 7.4 Lanes, limits and backpressure

Each address has two **lanes**: `small`, for frames up to `small_frame_bytes` (*provisional*: 64 KiB), such as application heartbeats and control calls, and `bulk`, for the rest. The broker picks the lane from the frame size. Lanes are invisible to a node, except that frames may arrive in a different order than they were sent. The endpoint already copes with that (section 6.3).

`recv` serves both lanes: up to half of `recv_batch_bytes` from the small lane, then the rest of the batch from the bulk lane. A lane that fills less than its half gives the remainder to the other. So a small frame never waits behind bulk frames, and neither lane starves. A node could cut bulk data into small frames to jump ahead; the small lane's limits and the half-batch rule cap the gain.

This specification bounds memory in these places. A frame counts against them while it is queued or delivered but not yet acknowledged.

- Each lane of each address has a limit: `queue_frames` frames, and in bytes `small_queue_bytes` (small lane) or `queue_bytes` (bulk lane).
- Each session has a total limit, `session_bytes`, across all its bulk lanes. The small lanes are bounded by their own limits and by `max_nodes`.
- Each sender has a **share** of each lane's limits: `sender_share` (*provisional*: one quarter, in frames and in bytes), but never less than one frame, and never less than the largest frame the lane takes, so a legal frame can always be queued.

Limits are per lane so a queue full of large frames cannot refuse a heartbeat. The share is about fairness, not only hostile nodes: when many nodes send large frames at once, a few cannot fill an address's queue.

When any limit would be passed, `send` fails with `queue_full`. The sender waits (exponential back-off) and tries again. A stream adapter stops reading from its local socket while a send is waiting. That lets TCP slow the application. Credit-based flow control is not part of this specification.

**Redelivery must not outrun delivery.** A frame is acknowledged only after the node has received the whole `recv` response. If that takes longer than `ack_timeout`, the broker redelivers frames still in transit, and on a slow link nothing completes (`docs/measurements.md`, section 2). With `p` concurrent `recv` calls of up to `B` bytes each over a link of `R` bytes per second, a response takes about `p × B ÷ R` seconds. `ack_timeout` must exceed that.

## 8. Errors

Broker operations use these abstract error codes. Section 10 maps them to HTTP, except `timeout` and `peer_gone`, which only adapters and endpoints use.

| Code | Meaning | Caller action |
|---|---|---|
| `unauthorized` | No credential, or an unknown credential. | Stop. Do not retry. |
| `forbidden` | The credential is valid but may not do this. | Stop. Do not retry. |
| `session_gone` | The session ended (revoked, lease lapsed, session TTL, restart, or it never existed). | Stop. The session is over. |
| `unknown_dest` | The destination address has not been minted in this session. | Fix the caller, or wait for the node to be minted. |
| `conflict` | The address has already joined, so it cannot be minted again. | Fix the caller. |
| `queue_full` | A queue limit, the session limit or the sender's share was reached. | Retry with back-off. |
| `too_large` | The frame is larger than `max_frame`. | Fix the caller. Do not retry. |
| `bad_frame` | The frame or request is not valid. | Fix the caller. Do not retry. |
| `unavailable` | The broker cannot serve now. | Retry with back-off. |
| `timeout` | A deadline passed (used by adapters for RPC deadlines). | Adapter decides. |
| `peer_gone` | The other side of a channel left. | Close the channel. |

A channel `close` frame carries `status` with `ok` or one of these codes.

## 9. Broker API and store interface

### 9.1 Data operations (node credential unless noted)

These are the operations a node can call on a broker, in language-neutral form. Section 10 gives them over HTTP.

| Operation | Input | Output | Notes |
|---|---|---|---|
| `connect` | connection string | a connection | Fails with `unauthorized` or `session_gone`. |
| `info` | none | `spec_version`, `max_frame`, `frame_ttl` | Any credential. A caller refuses a broker whose `spec_version` it does not support. |
| `send` | `dest`, frame, optional `ttl` | success, or an error | `dest` is any minted address of the session. |
| `recv` | `wait` seconds | a list of `(delivery_id, src, frame)` with at least one entry, or empty after `wait` | Long poll. The broker holds it at most 30 s, whatever `wait` says. Reads the caller's own address. The list holds up to `recv_batch_bytes` (*provisional*: 8 MiB) of frames, and always at least one, small-lane frames first (section 7.4). Many calls may run at once. A `delivery_id` is opaque: a node only passes it back to `ack`. |
| `ack` | list of `delivery_id` | success | Called on receipt (section 7.1). |
| `close` | none | none | Releases the connection. |

`connect` and `close` act on the caller's side only. They send no HTTP request, so they are not in section 10.

### 9.2 Control operations (launcher)

| Operation | Credential | Input | Output |
|---|---|---|---|
| `register` | master secret | none | `session_id`, admin credential |
| `mint` | admin | list of addresses | map of address to node credential |
| `revoke` | admin | none | none (idempotent) |
| `renew` | admin | none | seconds until the lease or the session TTL ends, whichever is first |
| `alive` | any | none | the same number, or `session_gone` |
| `presence` | admin | none | map of address to `{joined, idle}` |
| `stats` | admin | none | counters per session (frames and bytes per address, session bytes) |

**Presence.** A node is `joined` after its first successful `send` or `recv`. `idle` is the number of seconds since its latest `send`, `ack`, or `recv` (when it starts or returns frames), or null if it has made no call. An empty long poll does not reset it, so a polling node can show `idle` up to its `wait`. A launcher that waits for all nodes to join waits for `joined`. A launcher that watches for a silent node reads `idle` and calls `revoke` when its own rule is broken, for example "the hub has been idle for 60 seconds".

### 9.3 Store interface

The store is internal to a broker and not part of the wire protocol. A store is a set of named queues with a visibility timeout. It holds no credentials, applies no limits, knows nothing about lanes and never waits. The broker does all of that: it names the queues, keeps its own in-memory record of what is queued so that limits and expiry are exact whatever the store, and looks again every `recv_recheck` (*provisional*: 0.5 s) in a waiting `recv`, because a store redelivers silently when a visibility timeout ends.

| Operation | Meaning |
|---|---|
| `create(session)` | A session exists. Called once, before any other call for it. |
| `push(session, queue, entry)` | Queue an entry (id, sender, frame, expiry time). |
| `pop(session, queue, max_bytes, visible_for)` | Return at once. Give `(delivery_id, entry)` pairs: up to `max_bytes` of frames, but at least one if any is queued. Give an empty list if none is. An entry that is not acked within `visible_for` seconds is queued again with a new `delivery_id`. An expired entry is never returned. |
| `ack(session, queue, delivery_ids)` | Remove delivered entries. Return the entry ids really removed. Unknown or old ids are ignored. |
| `purge(session)` | The session ended. Delete everything. |

A store needs no ordering guarantee and no per-sender counts, and it needs no priorities. It must honour an entry's expiry time on the clock it was given. The in-memory store is the default and the reference. This interface is **provisional** until a second store exists to test it.

## 10. The broker's HTTP API

The endpoints are defined in `docs/openapi.yaml`. This table is a summary.

| Operation | Request | Success | Credential |
|---|---|---|---|
| `register` | `POST /sessions`, header `X-Master-Secret` | `201`, JSON `session_id`, `credential` | master secret |
| `mint` | `POST /sessions/{id}/nodes`, JSON `{"addresses": [...]}` | `200`, JSON map address to credential | admin |
| `revoke` | `DELETE /sessions/{id}` | `204` | admin |
| `renew` | `POST /sessions/{id}/renew` | `200`, JSON remaining | admin |
| `alive` | `GET /sessions/{id}/alive` | `200`, JSON remaining | any |
| `presence` | `GET /sessions/{id}/presence` | `200`, JSON | admin |
| `stats` | `GET /sessions/{id}/stats` | `200`, JSON | admin |
| `info` | `GET /sessions/{id}/info` | `200`, JSON | any |
| `send` | `POST /sessions/{id}/send/{dest}?ttl=S`, body = frame (`application/octet-stream`) | `204` | node |
| `recv` | `GET /sessions/{id}/recv?wait=S` | `200`, body = records (below); `204` if empty | node |
| `ack` | `POST /sessions/{id}/ack`, JSON `{"ids": [...]}` | `204` | node |

All requests except `register` carry `Authorization: Bearer <credential>`. The broker answers no `HEAD` requests, because a `HEAD` on `recv` would take a frame off the queue. A request body above `max_frame` plus 1 MiB gets `413 too_large` on any route.

**`recv` body.** The body is a series of records, each: 4 bytes record length (big-endian, counting the bytes after it), 8 bytes `delivery_id` (big-endian), 1 byte `src` length, the `src` bytes (UTF-8), then the frame bytes (the rest of the record).

**Reverse proxy.** It SHOULD terminate TLS, because credentials travel in headers. It MUST NOT buffer responses (`recv` is a long poll), MUST accept request bodies of at least `max_frame` bytes, and MUST allow a read timeout above 30 s. `POST /sessions` is the only way to guess the master secret without a credential, so it MUST also limit that call per source address. `nginx.conf.example` does all of this.

Error mapping:

| Code | HTTP status |
|---|---|
| `unauthorized` | 401 |
| `forbidden` | 403 |
| `session_gone` | 410 |
| `unknown_dest` | 404 |
| `conflict` | 409 |
| `queue_full` | 429 (with `Retry-After`) |
| `too_large` | 413 |
| `bad_frame` | 400 |
| `unavailable` | 503 |

An error response has a JSON body `{"error": <code>, "detail": <text>}`.

## 11. Adapters

An adapter is not part of the broker API. This section states what the two adapters need from the layers below.

### 11.1 Flower

- **Spoke adapter (beside each SuperNode):** a local HTTP server. The SuperNode connects to `127.0.0.1`. The adapter turns each request into an RPC channel and returns the response. `meta` carries the path and headers.
- **Hub adapter (beside the SuperLink):** it applies the allowlist of `/v1/fleet/*` paths and replays calls to the local SuperLink.
- **The spoke adapter must map errors to what the SuperNode accepts** (read from Flower 1.43.0, `flwr/supercore/retry/http_retry.py`):
  - The SuperNode retries forever, with back-off up to 20 s, on 503, 504 and on connect, read, write and pool errors.
  - `403` makes it stop cleanly (`RunNotRunningException`). `401` makes it stop the process.
  - Any other status, including `404`, `410`, `429` and `502`, makes it give up with an error.
  - So `session_gone`, `unauthorized` and `forbidden` MUST become `403` (a clean stop). `queue_full`, `unavailable` and an RPC `timeout` MUST become `503` or `504`. A `429` from the broker MUST NOT reach the SuperNode. `unknown_dest` is a configuration fault and may become `503`.
  - `bad_frame` and `too_large` mean an adapter fault that a retry cannot fix. They MUST NOT become `503` or `504`; the SuperNode then gives up with an error.
- **Time budget:** the SuperNode's default call timeout is 30 s. The heartbeat call (`send-node-heartbeat`) has **5 s**. The broker round trip, plus the hub adapter, plus the SuperLink must answer a heartbeat inside 5 s. The RPC deadline of the adapter should be below 30 s.
- **Duplicates:** a SuperNode retry after a timeout is a new channel (section 7.3), so the SuperLink may run a call twice. The adapter relies on the application's tolerance of that.

### 11.2 FLARE

*Design only: not implemented.*

- **Method:** a plain byte tunnel for `tcp` (or `http`). FLARE keeps its own mTLS from end to end through the adapters and the broker. The adapters do not end TLS. The broker carries ciphertext.
- **Spoke adapter (FLARE client site):** it listens on a fixed local address. FLARE connects to it. Each accepted connection opens one stream channel to `hub`.
- **Hub adapter (FLARE server):** for each opened channel it opens an outbound connection to the local FLARE server port and copies bytes both ways. The adapter never accepts a connection from the network.
- **Assumptions about FLARE (NVFlare commit 3a7f077):** `get_ssl_context` sets `check_hostname = False` and checks the certificate against the provisioned CA only, so a localhost target does not break the handshake for the tcp driver. The `tcp` driver makes one outbound socket and reads on the same connection. FLARE reconnects a dropped connector by itself, so closing a channel is recoverable.
- **Time budget:** FLARE sends a heartbeat PING after 60 s idle and does not close on a missing reply. A blocked send fails after 30 s (`streaming_send_timeout`) and a stall warning appears after 45 s. The adapter must read its local socket only while the broker accepts data, and a stalled send must not last 30 s.
- **Limit:** a byte tunnel cannot filter messages. FLARE's own authorization does that.
- **Not supported:** the `grpc` driver builds its own credentials, and a localhost target may fail its host check. Use `tcp` or `http`.

## 12. Parameters (provisional)

Each one is a setting, and each default is provisional. `docs/measurements.md` supports `ack_timeout`, the back-off, `recv_recheck`, the lanes and the poller count. The others are guesses.

| Parameter | Default | Section | Note |
|---|---|---|---|
| `poll_wait` | 25 s | 9.1 | The `wait` an endpoint asks of each `recv`. |
| `pollers` | 4 | 7.4 | `p`. The Flower spoke adapter uses 2. |
| `ack_timeout` | 5 s | 7.1 | **Must exceed `p × B ÷ R`** (section 7.4). |
| `frame_ttl` | 120 s | 7.1 | A closed channel is remembered for twice this (section 6.3). |
| `sender_share` | 1/4 | 7.4 | |
| `coalesce_delay` | 10 ms | 6.2 | |
| `recv_batch_bytes` | 8 MiB | 9.1 | |
| `lease` | 120 s | 4.2 | A launcher renews every 30 s. |
| `session_ttl` | 6 h | 4.2 | |
| `max_frame` | 4 MiB | 5.2 | FLARE chunks at 1 MB. |
| `queue_frames`, `queue_bytes` | 1024 frames, 64 MiB | 7.4 | Bulk lane of one address. |
| `small_frame_bytes` | 64 KiB | 7.4 | |
| `queue_frames`, `small_queue_bytes` | 1024 frames, 4 MiB | 7.4 | Small lane of one address. |
| `session_bytes` | 256 MiB | 7.4 | All bulk lanes of a session. |
| `recv_recheck` | 0.5 s | 9.3 | |
| `reorder_bytes` | 64 MiB per channel | 6.3 | |
| RPC deadline | 25 s | 11.1 | Below the SuperNode's 30 s call timeout. |
| send back-off | 0.05 s doubling to 0.25 s | 7.4 | Wait after `queue_full`. |
| `max_nodes` | 64 | 4.1 | |

## 13. Conformance tests

There are two conformance suites.

**API conformance** runs against a broker, both in process and over HTTP. It checks:

- the four rules of section 4.3 (a node cannot read another address, cannot forge `src`, cannot reach another session, cannot call an admin operation);
- the size limit, the queue limits, the sender share and `unknown_dest`;
- at-least-once with ack and redelivery, `ttl` expiry, a late ack of an expired frame, and competing pollers;
- a repeated `mint` of an address that has not joined, and `conflict` for one that has;
- `revoke`, lease and session TTL behaviour.

**Store conformance** runs against each store. It checks push, pop, ack, the visibility timeout with new delivery ids, expiry, a pop that never waits, and purge.

## 14. Known limitations and out of scope

Known limitations:

1. **Mixed responses.** A small frame can share a `recv` response with bulk frames and wait for all of it (`docs/measurements.md`, section 2). A `recv` for the small lane alone would fix this.
2. **A lost `recv` response.** The frames return only after `ack_timeout`, so a heartbeat can arrive past Flower's 5 s (`docs/measurements.md`, section 3). A token on `recv`, which lets a caller name a lost call, would fix this.
3. **One process.** Sessions live in one broker process (restart: section 7.3). Several processes would need shared session state, which is not designed.
4. **Flooding.** A hostile node can use its whole share of every lane (section 7.4). This is denial of service only: it cannot read other addresses or forge `src`. Request-rate limits belong to the reverse proxy. Tighter limits are possible if a session's nodes are ever mutually untrusted.
5. **Flower duplicates.** A repeated SuperNode call runs again at the SuperLink (section 7.3). Tolerance is checked for one app only (`docs/measurements.md`, section 1).
6. **FLARE timeouts.** FLARE's job-level heartbeat and cell request timeouts (in `nvflare/private/`) have not been analysed. A slow broker could trip them.

Out of scope for this specification:

- End-to-end encryption by the endpoint. FLARE gets it from mTLS. Flower does not get it yet.
- Send restrictions between nodes in the broker (section 3).
- Broadcast. An adapter sends to each address in turn.
- Nodes that relay for other nodes (FLARE hierarchies) need no broker change, but are not designed.
- Connecting to an application deployment that already exists outside the session. A session is created with fresh processes.
- Stores other than the in-memory default.
- Removing a single node, and capability flags such as `ordered` and `persistent`. A crashed node is replaced by minting a new address.
- A command-line interface. Orchestration is a library for now.
- Credit-based flow control and per-credential rate limits.
