# Task: Phase 4 — cluster groups + remote transport

- [x] `ClusterGroup` / `createClusterGroup` (transport, auth, policies) with actor → group → supervisor binding
- [x] Socket.IO transport (`socket.io` + `socket.io-client`, verified on Bun 1.4.4) with inbound reply routes
- [x] HTTP transport (`Bun.serve`, POST `/future/send`)
- [x] One strict zod `RemoteEnvelope` for both transports; canonical JSON + HMAC-SHA256
- [x] Auth: handshake HMAC, envelope signature, ±30s timestamp, replay cache, actor allowlist
- [x] Policies: 1 MiB frame cap, per-peer token-bucket rate limit
- [x] `send`/`ctx.send` accept `ActorRef | ActorAddress` (addresses stay internal)
- [x] Same-node sends stay local; unclustered actors local-only; cross-cluster → `cluster_mismatch`
- [x] Worker `SEND_TO` and child spawns carry the cluster binding
- [x] Error codes: +`unknown_node`, `transport_failed`, `auth_failed`, `cluster_mismatch`, `rate_limited`; −`foreign_node`
- [x] Tests `tests/future/transport.spec.ts` (12); docs: README, `docs/transport.md`, spec §5, context.md
- [x] typecheck + 466/466 tests green, build clean

## Design
- Cluster-scoped addresses (`cluster?` internal); `send` extracts `.address` from refs.
- `Ok` = handed to the transport, not handled.
- Transport failure ≠ actor death; no retries/offline queue yet (Phase 5).
- Tier 2/SAB never crosses the wire. Cross-node link/monitor/DOWN deferred.

## Follow-up (deferred)
- Phase 5: request/response with correlation ids + reconnect/backoff.
- Phase 7: per-actor capability tokens (cluster HMAC is node-level trust today).
- Phase 8: large remote data (chunking/remote refs) instead of JSON copies.

## Learnings
- Socket.IO 4.8 works on Bun 1.4.4 with `node:http`; inbound sockets serve as reply routes.
- Free-port probing before binding keeps loopback transport tests deterministic.
- `Err` is string-only in slang 0.2.3 — typed codes live in `error`, detail in `raw`.
- Worker children need the cluster **name** passed through INIT/SPAWN_CHILD; the handle stays supervisor-side.
