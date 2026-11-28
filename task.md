# Task: Phase 5 — request/response over messaging

- [x] `Message.id` correlation only on request messages; `ctx.reply(m, data)` hides it
- [x] `supervisor.request` / `ctx.request` → `Promise<Result<Message, ActorErrorCode>>`
- [x] Local/worker pending maps + `REQUEST` / `REQUEST_RESULT` / `REPLY` worker protocol
- [x] Remote `kind: "request"` envelope answered transport-natively (Socket.IO ack / HTTP 200 body)
- [x] Reply envelopes HMAC-signed; validated against request id + target + cluster
- [x] `request_timeout` (caller default 5 s, receiver clamp 30 s, max 60 s)
- [x] Pending requests fail on target terminate and supervisor shutdown (no hangs/leaks)
- [x] Cross-cluster/unclustered requests map to `cluster_mismatch`
- [x] Tests `tests/future/request.spec.ts` (15); docs: README, `docs/transport.md`, spec §5, context.md
- [x] typecheck + 481/481 tests green, build clean

## Design
- `request` returns the reply Message (`msg: "reply"`, `from` = target).
- Replies are transport-native, not a second routed envelope.
- At-most-once; no retries/offline queue (Socket.IO reconnect only).

## Follow-up (deferred)
- Phase 7: per-actor capability tokens (cluster HMAC is node-level trust).
- Phase 8: large remote data (chunking/remote refs) instead of JSON copies.
- Cross-node link/monitor/DOWN remains unbuilt.

## Learnings
- Reusing `RemoteEnvelope` for send/request/reply with a strict schema keeps one
  validator; `timeoutMs` is signed and only valid on requests.
- Socket.IO acks and HTTP response bodies both carry the signed reply envelope,
  so the sender validates one shape regardless of transport.
- Supervisor pending maps must be cleaned in three places: timeout, actor
  terminate, and shutdown.
