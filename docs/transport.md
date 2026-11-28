# Clusters and Transport

**Category:** Guide

Connect several Future runtimes so actors can message each other across nodes

## Intent

Actors should not change shape when they move across a network. A cluster group
declares how nodes reach each other and who may join. Once bound, `send`,
`request`, and data references work the same way locally and remotely.

## Declaring a cluster

```typescript
import { createClusterGroup, createSupervisor } from "@nilejs/future";

const compute = createClusterGroup({
  name: "compute",
  transport: {
    type: "socket.io",
    listen: { port: 4700 },
    peers: { "node-b": "ws://10.0.0.2:4701" },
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

For HTTP, use `type: "http"` and `http://` peer addresses.

## Binding

An actor joins a cluster through the nearest declaration:

1. `ActorConfig.cluster`
2. `ActorGroupConfig.cluster`
3. `SupervisorConfig.cluster`
4. none, so the actor stays local

Children inherit their parent's cluster. An actor with no cluster can message
actors on the same supervisor only.

Actors in different clusters cannot message each other.

## Sending

```typescript
const echo = supervisor.spawn(handler, { name: "echo" });

const sent = await supervisor.send(echo, "ping", { n: 1 });
```

Inside an actor body, use `ctx.send(other, "ping", { n: 1 })`. The call accepts an
actor handle or an address. A message includes `from`, the sender's address. See
[Addressing](./addressing.md).

## Request and response

```typescript
const reply = await supervisor.request(echo, "ping", { n: 1 }, { timeoutMs: 2000 });
```

The target replies with `ctx.reply(m, data)`. Replies return over the connection
used for the request. See [Request and Response](./request-response.md).

## Data references

Store a value once and send a reference:

```typescript
const ref = await supervisor.data.put({ report: "..." });
await supervisor.send(remoteActor, "use-report", { ref });
```

See [Data References](./data.md).

## Errors

`send` and `request` return a typed result. The common codes are:

| Code | Meaning |
|---|---|
| `unknown_address` | No live actor matches the address |
| `actor_terminated` | The target stopped before delivery |
| `unknown_node` | No peer is configured for the target node |
| `transport_failed` | The connection or write failed |
| `auth_failed` | The peer rejected the connection or signature |
| `cluster_mismatch` | Sender and target are not in the same cluster |
| `rate_limited` | The peer rejected the message for rate |
| `send_timeout` | An HTTP send timed out |
| `request_timeout` | No reply arrived in time |
| `delivery_failed` | The message was invalid or too large |

Read the code for branching and the message for a readable detail:

```typescript
const sent = await supervisor.send(remoteActor, "ping");
if (sent.isErr) {
  println(sent.error, sent.raw?.message);
}
```

## Security

- Each node proves cluster membership and each message is signed with the cluster secret.
- A cluster secret must be at least 16 bytes. Use 32 or more.
- Signing proves origin and detects changes. It does not encrypt. Terminate TLS in front of the transport.
- A node holding the secret can act for any actor in the cluster.
- `allowActors` limits which actor names a node accepts.
- `maxMessageBytes` limits one message. `rateLimit` limits messages per peer.

## Connection behavior

- Socket.IO keeps one connection per peer. An inbound connection also carries replies, so a node which dials in can answer without a peer entry back.
- HTTP sends each message as a POST. A request returns the reply in the response. A send returns once the peer accepts it.
- Socket.IO preserves order on one connection. There is no ordering across nodes or connections.
- A transport failure is a delivery error. It does not stop actors or trigger supervision.

## Limits

- Shared memory and Tier 2 handles stay local. Remote payloads are JSON.
- No automatic retries and no offline queue. A send to a disconnected peer fails.
- Peer addresses are explicit. There is no discovery service.
- Remote supervision events stay within a supervisor.

## Lifecycle

A supervisor binds a cluster on creation or when its first actor uses it, and
releases it on `shutdown()`. The listener and connections close when the last
supervisor releases. `cluster.close()` closes immediately.

A cluster handle belongs to one node. Supervisors on the same node may share it.
Binding the same handle to a different node throws.

## See Also

- [Addressing](./addressing.md)
- [Request and Response](./request-response.md)
- [Data References](./data.md)
- [Capabilities](./capabilities.md)
