# Intent: Phase 5 — request/response over the actor model

Status: **implemented** (local/worker/remote, transport-native replies). See task.md.

## Goal
Add `request()` as request/response **over messages**, local and remote, without
turning actors into remote objects. Fire-and-forget `send` keeps its current
semantics; `request` adds a correlation id, a timeout, and a reply.

## DX (must match local everywhere)
```typescript
// caller (main thread or any actor, local or remote)
const reply = await supervisor.request(greeter, "greet", { name: "Ada" }, { timeoutMs: 2000 });
if (reply.isOk) println(reply.value.data);

// target actor
greet: (m) => ctx.reply(m, { text: `hi ${m.data.name}` }),
```
- `request(to: ActorRef | ActorAddress, msg, data?, { timeoutMs? })`
  returns `Promise<Result<Message, ActorError>>` — the reply as a normal message
  (`from` = target address, `data` = reply payload, `msg` = `"reply"`).
- `ctx.reply(m, data?)` replies to the request message; it is a no-op `Err` for
  non-request messages.
- `send`/`emit`/`match`/supervision/clusters look and behave exactly as they do
  locally. The only gap stays Tier 2.

## Message correlation
- `Message` gains optional `id?: string` — present only for request messages.
- `ctx.reply(m, data)` uses `m.id` + `m.from`; the user never handles ids.
- Non-request messages are unchanged; `id` absent.

## Transport model (decided shape to confirm)
Replies are **transport-native**, not a second routed message:
- **Local / worker:** supervisor pending map `id → { resolve, timer, target }`;
  `ctx.reply` resolves it directly.
- **Socket.IO:** `request` envelope sent with an ack; the peer's ack payload is
  the signed reply envelope. No extra connection or `reply` route.
- **HTTP:** `POST /future/send` with a request envelope holds the response open:
  200 + signed reply envelope, 504 on request timeout. The receiver waits for
  `ctx.reply` before responding (bounded).
- A reply envelope is not delivered to any actor callback; it resolves the
  caller's pending request only.

## Envelope extensions (`envelope.ts`)
```typescript
kind: "send" | "request" | "reply";
// request: timeoutMs?: number (clamped 1..60s on the receiver)
// reply:   msg = "reply", data?, from = replying actor, to = requester
```
- Same strict zod schema, canonical JSON, HMAC, ts window, replay cache.
- Reply envelopes carry their own `id` correlation, `from`/`to`, signature; the
  caller verifies the reply's `id`, `from` (must equal the request target), and
  signature before resolving.
- `timeoutMs` is included in the signed canonical payload.

## API additions
```typescript
Supervisor.request(to, msg, data?, options?: { timeoutMs?: number }): Promise<Result<Message, ActorError>>
ActorContext.request(...)   // same
ActorContext.reply(m: Message, data?: unknown): void   // request messages only
Message.id?: string
```
- Error code `request_timeout` added to `ActorErrorCode`.
- All existing routing rules apply: unclustered remote → `cluster_mismatch`,
  unknown actor → `unknown_address`, cross-cluster → `cluster_mismatch`,
  auth/signature failures → `auth_failed`.

## Worker protocol
- `REQUEST { requestId, to, msg, data?, timeoutMs? }` (worker → main)
- `REQUEST_RESULT { requestId, reply?: { msg, data, from }, error? }` (main → worker)
- `REPLY { id, data? }` (worker → main) for inbound remote/local requests
- Pending maps time out and are rejected on `TERMINATE`.

## Semantics
- **At-most-once**: one request, one reply. No automatic retry, no offline queue.
  Socket.IO's built-in reconnect is the only reconnection; in-flight requests
  fail with `request_timeout` / `transport_failed`.
- Receiver waits at most the request's `timeoutMs` (clamped, default 30 s for
  HTTP/socket-handled requests) for `ctx.reply`; timeout → caller gets
  `Err("request_timeout")`.
- If the target terminates before replying → `Err("actor_terminated")` where the
  runtime can observe it; otherwise timeout.
- Requests do not affect supervision and are not delivered to subscribers.
- Remote request data remains JSON; Tier 2 is still local-only.
- Cross-node link/monitor/DOWN remains out of scope.

## Implementation
1. `types.ts` — `Message.id?`, request/reply worker messages, API signatures,
   `request_timeout` code, envelope kind union.
2. `envelope.ts` — kind-aware schema (send/request/reply), `timeoutMs` signing,
   reply builders/validation.
3. `supervisor.ts` — outbound pending map (`request`), inbound request registry
   (`ctx.reply`), local delivery with `id`; routeRequest mirroring routeSend;
   worker REQUEST/REPLY handlers; cleanup on terminate/shutdown.
4. `worker-bootstrap.ts` — `ctx.request` (REQUEST protocol) and `ctx.reply`
   (REPLY protocol); pending maps cleared on TERMINATE.
5. `cluster.ts` — `Transport.request(envelope)`:
   - Socket.IO: emit with ack + timeout, validate reply envelope.
   - HTTP: POST and parse the reply body, map 504 → `request_timeout`.
   - Inbound: `handleInboundRequest` delivers and awaits `ctx.reply`, then acks
     (socket) or responds (HTTP).
6. Tests `tests/future/request.spec.ts`.
7. Docs — README Request/Response, `docs/transport.md`, spec §5, context.md.

## Test plan (~12)
1. Local request/reply returns the reply message with target `from`.
2. Request timeout → `Err("request_timeout")`; pending entry cleaned.
3. `ctx.reply` on a non-request message is rejected/no-op.
4. Unknown/terminated target errors.
5. Worker caller → local target; local caller → worker target.
6. Socket.IO request/reply with the same callback code as local.
7. HTTP request/reply (200 body) and timeout (504 → `request_timeout`).
8. Worker → remote request, remote → worker reply.
9. Tampered/forged reply envelope rejected (`auth_failed`).
10. Concurrent requests correlate correctly and resolve independently.
11. Cross-cluster and unclustered remote requests map to `cluster_mismatch`.
12. Shutdown/terminate rejects outstanding pending requests (no leak/hang).

## Non-goals
- Automatic retries, offline queues, exactly-once delivery.
- Request fan-out/batching, RPC proxies, remote method calls.
- Cross-node link/monitor/DOWN.
- Tier 2 over the wire or large-payload streaming (Phase 8).
- Per-actor capability tokens (Phase 7); cluster HMAC remains the auth level.

## Decisions to confirm
1. `request` returns the reply **Message** (not just `data`), fixed tag `"reply"`.
2. Replies are **transport-native** (socket ack / HTTP body), not a routed reply
   message.
3. Add `request_timeout`; receiver clamps `timeoutMs` (default 30 s).
4. No automatic retry/offline queue in this phase.
