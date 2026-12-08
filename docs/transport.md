# Clusters and Transport

Connect multiple Future runtimes over socket or HTTP transport so actors message across nodes with the same API

## Declaring a cluster

Create a cluster handle with `createCluster` and bind it to your supervisor:

```typescript
import { createCluster, createSupervisor } from "@nilejs/future";

const compute = createCluster({
  name: "compute",
  transport: "socket",
  listen: { port: 4700 },
  peers: { "node-b": "ws://10.0.0.2:4701" },
  secret: clusterSecret,
  policies: {
    maxMessageBytes: 1_048_576,
    rateLimit: { perSecond: 200, burst: 400 },
    allowActors: ["echo", "worker"],
  },
});

const supervisor = createSupervisor({ node: "node-a", cluster: compute });
```

For HTTP transport, set `transport: "http"` and use `http://` peer URLs. Structured `{ transport: { type, listen, peers }, auth: { secret } }` config is also accepted.

Call `await compute.ready()` when using `port: 0` or when you need to wait until the listener is bound before dialing peers.

## Binding rules

An actor joins the cluster declared closest to it:

1. `ActorConfig.cluster`
2. `ActorGroupConfig.cluster`
3. `SupervisorConfig.cluster`
4. none (the actor stays local to its supervisor)

Child actors inherit their parent's cluster. Actors in different clusters cannot message each other.

## Sending across nodes

`send`, `fanOut`, and reactive replies work identically locally and across nodes. When sending to a remote `{ node, actor }` address from a clustered supervisor or actor, the bound cluster name is inherited automatically:

```typescript
const echo = supervisor.spawn(handler, { name: "echo" });

const sent = await supervisor.send(echo, "ping", { n: 1 });
const remote = await supervisor.send({ node: "node-b", actor: "echo" }, "ping", { n: 2 });
if (sent.isErr) {
  println(sent.category, sent.error);
}
```

Inside an actor body, reply to remote senders with `self.send(msg.from, "pong", data)` or `ctx.send(msg.from, "pong", data)`. Over `socket` transport, replies can travel back over the inbound connection even when the responding node has no `peers` entry for the caller.

## Data references

Store a large JSON payload once on the cluster node and send only its reference:

```typescript
const put = await supervisor.data.put({ report: "..." });
if (put.isOk) {
  await supervisor.send("use-report", { ref: put.value }, { to: remoteActor });
}
```

See [Data References](./data.md).

## Error categories

| Category | Meaning |
|---|---|
| `UNKNOWN_ADDRESS` | No live actor matches the target address |
| `ACTOR_STOPPED` | The target stopped before delivery |
| `UNKNOWN_NODE` | No peer is configured for the target node |
| `TRANSPORT_FAILED` | The connection or network write failed |
| `AUTH_FAILED` | The peer rejected the connection, signature, or actor allowlist |
| `CLUSTER_MISMATCH` | Sender and target are not in the same cluster |
| `RATE_LIMITED` | The peer rejected the message for exceeding its rate limit |
| `SEND_TIMEOUT` | Delivery timed out waiting for the peer |
| `DELIVERY_FAILED` | The message was invalid or exceeded `maxMessageBytes` |

## Security

- Every node proves cluster membership and signs every message with `auth.secret`.
- `auth.secret` must be at least 16 bytes; use 32 or more in production.
- Signing verifies origin and integrity; terminate TLS in front of the transport for encryption.
- `allowActors` restricts which actor names a node accepts from remote peers.
- `maxMessageBytes` caps individual frame size; `rateLimit` bounds per-peer message rate.

## Connection behavior

- **`socket`:** maintains one persistent WebSocket connection per peer and preserves order on a single connection.
- **HTTP:** sends each message as a POST and resolves once the peer accepts it.
- A transport failure returns an `Err` to the sender; it never crashes actors or triggers supervision.

## Lifecycle and constraints

- A supervisor binds its cluster on creation (or first use) and releases it on `shutdown()`. The listener closes once the last bound supervisor shuts down, or immediately on `cluster.close()`.
- One cluster handle belongs to one node; binding the same handle to a second node throws.
- Shared memory stays local to one runtime; remote payloads are JSON.
- Delivery is direct with no offline queue or automatic retry.

## See Also

- [Messaging](./messaging.md)
- [Addressing](./addressing.md)
- [Data References](./data.md)
- [Capabilities](./capabilities.md)
