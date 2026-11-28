# Clusters & Remote Transport

Remote actors use the same API as local actors. The only difference is
declaration: a **cluster group** binds transport, auth, and policies, and is
attached to a supervisor, a supervision group, or an individual actor.

## Declaring a cluster

```typescript
import { createClusterGroup, createSupervisor } from "@nilejs/future";

const compute = createClusterGroup({
  name: "compute",
  transport: {
    type: "socket.io",
    listen: { port: 4700 },                     // optional; host default 127.0.0.1
    peers: { "node-b": "ws://10.0.0.2:4701" },  // node id -> endpoint
  },
  auth: { secret: clusterSecret },
  policies: {
    maxMessageBytes: 1_048_576,
    rateLimit: { perSecond: 200, burst: 400 },
    allowActors: ["echo", "worker"],
  },
});

const supervisor = createSupervisor({ node: "node-a", cluster: compute });
```

HTTP is the same shape with `type: "http"` and `http://` peer URLs.

### Binding resolution

1. `ActorConfig.cluster`
2. `ActorGroupConfig.cluster`
3. `SupervisorConfig.cluster`
4. none — actor is local-only

Children inherit their parent actor's cluster. Actors with no cluster cannot
cross a node boundary.

## Same API as local

```typescript
const echo = supervisor.spawn(handler, { name: "echo" });

await supervisor.send(echo, "ping", { n: 1 });   // ref OR address
```

Inside a callback, `msg.from` is the sender's handle; reply with
`ctx.send(msg.from, ...)`. `send` returns `Promise<ActorSendResult>`
(`Result<void, ActorErrorCode>`):

- `Ok` — handed to the transport; not proof of handling.
- `unknown_address` / `actor_terminated` — local resolution failed.
- `unknown_node` — no peer configured/connected for that node.
- `transport_failed` — dial/write/HTTP failure.
- `auth_failed` — handshake or envelope signature/timestamp/replay/allowlist.
- `cluster_mismatch` — endpoints are not in the same cluster.
- `rate_limited` — peer token bucket rejected the frame.
- `send_timeout` — HTTP request timed out.
- `delivery_failed` — malformed or oversized frame.

## Request / response

```typescript
const reply = await supervisor.request(echo, "ping", { n: 1 }, { timeoutMs: 2000 });
if (reply.isOk) println(reply.value.data);

// target actor
ping: (m) => ctx.reply(m, { pong: m.data }),
```

- Same API local, worker, or remote; `to` accepts a ref or address.
- The reply is a `Message` (`msg: "reply"`, `from` = target). Request messages
  carry an internal `id`; `ctx.reply` uses it — users never see it.
- Reply transport: pending map (local/worker), Socket.IO ack, or HTTP response
  body. Reply envelopes are HMAC-signed and checked against the request id and
  target before resolving.
- `request_timeout`: caller default 5 s, receiver clamp 30 s (max 60 s).
- At-most-once: no retries, no offline queue. Socket.IO reconnect is the only
  reconnection.

## Envelope

One zod-validated JSON envelope crosses both transports:

```typescript
type RemoteEnvelope = {
  v: 1;
  kind: "send";
  id: string;        // replay-cache key
  ts: number;        // freshness window (±30 s)
  from: { cluster: string; node: string; actor: string };
  to:   { cluster: string; node: string; actor: string };
  msg: string;
  data?: unknown;    // JSON only — no SAB handles
  sig: string;       // HMAC-SHA256 over the canonical fields
};
```

Strict schema: unknown keys, versions, and kinds are rejected before any actor
callback sees the frame.

## Auth

- **Membership:** Socket.IO handshake / HTTP request must carry a valid envelope
  signature; Socket.IO additionally validates a cluster/node HMAC during the
  handshake.
- **Per envelope:** HMAC over `v, kind, id, ts, from, to, msg, data`. Receivers
  check signature, cluster name, timestamp window, replay cache, and the
  `allowActors` policy.
- **Trust model:** node-level. A node holding the cluster secret can claim any
  actor in that cluster. Per-actor capability tokens/keys are a later phase.

## Transport behavior

- **Socket.IO:** one connection per peer node. An inbound connection is also
  registered as a reply route, so a node that dials in can receive replies
  without configuring `peers` back. Auto-reconnect is enabled, but sends while
  disconnected fail rather than queue.
- **HTTP:** stateless POST to `/future/send`. HTTP 202 = accepted; 4xx maps to
  the typed error codes above. Replies need the peer URL configured.
- **No ordering guarantee** across nodes or connections. Per-connection order is
  the transport's.
- **Transport failure is not actor death** — it never terminates actors or
  triggers supervision. Cross-node `DOWN` is not implemented.

## Limits (Phase 4)

- Tier 2 / shared memory is local-only. Remote `data` must be JSON-serializable.
- No request/response, acks, app-level retries, or offline queues (Phase 5).
- No remote spawn, code mobility, or node discovery. Peer URLs are explicit.
- No cross-cluster send; clusters are communication boundaries.

## Lifecycle

A supervisor retains a cluster when it is bound (supervisor creation or first
actor using it) and releases it on `shutdown()`. The listener and sockets close
when the last supervisor releases. `cluster.close()` force-closes.

A cluster handle is **node-scoped**: create one per runtime. Supervisors on the
same node may share it; binding the same handle to a different node throws.
