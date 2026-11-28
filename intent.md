# Intent: Phase 4 — remote transport via cluster groups

Status: **implemented** (Socket.IO + HTTP, cluster groups, envelope auth). See task.md.

## Direction (user-directed)
- **Socket.IO** is the WebSocket transport; **HTTP POST** is the HTTP transport.
  Each cluster picks one transport type when declared.
- **One zod-validated envelope** for both transports — the same JSON crosses
  either layer.
- **Cluster group** declares transport, auth, and shared policies. Binding it to
  a supervision tree or a single actor determines that actor's communication.
- **Remote actor auth** is required.
- **DX invariant:** apart from declaration, working with remote actors looks and
  behaves exactly like local actors. The only capability remote actors lack is
  Tier 2 (SAB) messaging.

## Cluster model
```typescript
const cluster = createClusterGroup({
  name: "compute",                          // identity; scopes addresses inside the cluster
  transport:
    | {
        type: "socket.io";
        listen?: { port: number; host?: string };       // host default 127.0.0.1
        peers?: Record<string, string>;                 // node id -> ws://host:port
      }
    | {
        type: "http";
        listen?: { port: number; host?: string };
        peers?: Record<string, string>;                 // node id -> http://host:port
      },
  auth: { secret: string },                 // cluster secret (HMAC key)
  policies: {
    maxMessageBytes?: number;               // default 1 MiB
    rateLimit?: { perSecond: number; burst: number };
    allowActors?: readonly string[];         // addressable actor names; omit = all
  },
});
```
Binding resolution: `ActorConfig.cluster` → `ActorGroupConfig.cluster` →
`SupervisorConfig.cluster` → none.
- Actor with **no** cluster = local-only; cannot cross a node boundary.
- Send allowed only when both endpoints share the same cluster `name`; anything
  else returns `Err("cluster_mismatch")`.
- `ActorAddress` gains an internal optional `cluster` field; user code never
  builds addresses (see DX below). Same-cluster, same-node sends stay on the
  existing local path — no socket hop.

## Envelope (single schema, both transports)
`src/future/envelope.ts` — zod strict schema, size-checked before parse:
```typescript
type RemoteEnvelope = {
  v: 1;
  kind: "send";
  id: string;                     // correlation id; replay cache key
  ts: number;                     // epoch ms; freshness window
  from: { cluster: string; node: string; actor: string };
  to:   { cluster: string; node: string; actor: string };
  msg: string;
  data?: unknown;                 // JSON only — no SAB/handles across the wire
  sig: string;                    // HMAC-SHA256 over canonical fields
};
```
- Socket.IO sends it as a `send` event payload.
- HTTP sends it as the POST body to `/future/send`.
- Oversize, malformed, unknown `kind`, or wrong `v` is rejected (HTTP 400 /
  socket close); nothing reaches an actor callback.

## Auth
- **Membership:** socket.io handshake auth / HTTP `Authorization` header proves
  the peer node holds the cluster secret.
- **Per-envelope:** HMAC over `v, kind, id, ts, from, to, msg, data` binds the
  sender address and prevents tampering. Receiver checks:
  signature → cluster name → timestamp window (default ±30 s) → replay cache
  (bounded LRU by `id`) → target resolution.
- **Trust level:** node-level trust. A compromised node holding the secret can
  claim any actor in its cluster. True per-actor authority (keys/capability
  tokens) is Phase 7; noted, not built.
- Failures map to `Err("auth_failed")` on send; inbound auth failures are
  dropped and counted, never delivered.

## Semantics (unchanged local surface)
- `ctx.send` / `supervisor.send` accept the actor handle you already have:
  `send(to: ActorRef | ActorAddress, msg, data?)` extracts `.address` internally.
  Docs/snippets pass `greeter`, never `{ cluster, node, actor }`.
- A remote handle is just the address another actor sent you; passing it is the
  only remote concept. No remote-object proxying.
- `Ok` = handed to the transport (queued/socket-written/HTTP 2xx accepted), not
  proof of handling. Phase 5 `request()` provides that.
- Local sends keep today's behavior exactly; callbacks, match, emit, tasks,
  supervision, and resource calls are unchanged.
- **Tier 2 stays local.** `ctx.write`/SAB handles never cross the wire; remote
  `data` must be JSON-serializable. This is the one documented capability gap.
- No ordering guarantee across nodes/connections; per-connection order is the
  transport's.
- Transport failure is a delivery failure, **not** an actor death — no local
  supervision/link cascade. Cross-node DOWN is out of scope.
- Socket.IO reconnection is allowed to reconnect the socket, but sends while
  disconnected fail rather than queue (`transport_failed`). No app-level retry
  or fan-out queue until Phase 5.
- Cluster transport lifecycle: refcounted — each supervisor retains a cluster on
  first use and releases on `shutdown()`; the listener/sockets close at zero.
  `cluster.close()` also forces it.

## Error codes
`ActorErrorCode` becomes: `unknown_address`, `actor_terminated`, `unknown_node`,
`transport_failed`, `auth_failed`, `cluster_mismatch`, `send_timeout`,
`delivery_failed`. `foreign_node` is removed (it was the "not implemented" code).

## slang-ts
Existing `Result`/`safeTry`/`match` stay the backbone. `createSignal` is used for
transport shutdown, and `createChannel` backs the inbound envelope queue only if
it removes code — no new task abstraction (`createStepper`/`taskGroup` unused).

## Implementation
1. `types.ts` — `ClusterConfig`, `ClusterGroup`, `RemoteEnvelope`,
   `SupervisorConfig.cluster?`, `ActorGroupConfig.cluster?`,
   `ActorConfig.cluster?`, `ActorAddress.cluster?`, error-code union, `send`
   target union.
2. `envelope.ts` — zod schemas + canonicalization + HMAC sign/verify + replay
   cache + size check.
3. `cluster.ts` — `createClusterGroup` (validates config, owns transport,
   node registry, per-peer connection state) + `createSocketIOTransport` and
   `createHttpTransport` behind one internal adapter:
   `{ send(envelope), onEnvelope(fn), close() }`.
4. `supervisor.ts` — resolve the actor's cluster at spawn (actor → group →
   supervisor); `routeSend` checks `cluster_mismatch`, then same-node vs
   transport; inbound envelope → local `deliverToActor`; `send` accepts refs;
   shutdown releases clusters.
5. `errors.ts` — only new codes.
6. Tests `tests/future/transport.spec.ts` + `cluster.spec.ts`.
7. Docs — README "Clusters & Remote", `docs/transport.md`, spec section,
   supervision note, context.md.

## Test plan
1. Same callback body runs unchanged on a local actor and a remote cluster actor.
2. Socket.IO: named actor on B receives A's `send`; `from` is A's address.
3. Socket.IO reply over the inbound connection without configuring B's peers.
4. HTTP: same envelope delivered via POST; `Ok` on 2xx.
5. Worker actor → remote node and remote node → worker actor (SEND_TO path).
6. Local-only actors unchanged (no cluster, no transport).
7. Errors: `unknown_node`, `transport_failed`, `auth_failed`,
   `cluster_mismatch`, unknown remote actor dropped.
8. Auth: bad signature, replay `id`, stale `ts`, wrong secret rejected.
9. Limits: oversize frame and rate-limit breach rejected.
10. Address with cluster survives supervised restart; remote send reaches the
    restarted instance.
11. Tier 2 remote gap documented (JSON data only; no handle crosses).

## Non-goals
- `request()`/response, acks, retries, offline queues (Phase 5).
- Cross-node link/monitor/DOWN.
- Remote spawn/code mobility; `mode: "remote"` stays unsupported.
- Tier 2/SAB over the network or large-data transfer (Phase 8).
- Per-actor capability tokens/keys; resource authorization policies (Phase 7).
- Node discovery/registry; cluster config is explicit per node.

## Dependencies (needs install approval)
- `socket.io` + `socket.io-client` (runtime). `zod` already present.
- HTTP transport uses `Bun.serve`; verify socket.io works on Bun 1.4.4 before
  committing to it (fallback: engine-level WS via Bun, same envelope).

## Decisions to confirm
1. Binding resolution actor → group → supervisor, with cluster-scoped sends and
   `cluster_mismatch` for cross-cluster attempts.
2. Internal `ActorAddress.cluster` (addresses stay opaque to users).
3. Auth: cluster-secret HMAC at node level now; per-actor capabilities Phase 7.
4. Phase 4 cluster policies limited to size/rate/actor allowlist; resource
   policies deferred to capabilities.
5. Refcounted cluster lifetime (close on last supervisor shutdown) vs explicit
   `cluster.close()` only.
