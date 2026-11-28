# Addressing

**Category:** Concept

Send a message to a specific actor without holding its reference

## Intent

Actors need a way to reach each other by identity. An address names an actor
without exposing a process handle. You pass the handle you already have, and the
runtime resolves the address for you.

## Addresses

```typescript
type ActorAddress = {
  cluster?: string;
  node: string;
  actor: string;
};
```

- `actor` is the stable name from `spawn(callback, { name: "greeter" })`. Names are unique per supervisor and survive a supervised restart.
- `node` identifies the runtime. Both sides use the same value when you configure `createSupervisor({ node: "node-a" })`.
- `cluster` appears for actors bound to a cluster. It stays internal to routing.
- Unnamed actors use their instance identifier, which changes after a restart.

You do not build addresses. Routing and supervision APIs accept an actor handle
or an address and read the address from it. `ActorRef.address` and `self.address` expose the
actor's own address when you need to store one.

## Sending

```typescript
const greeter = supervisor.spawn(handler, { name: "greeter" });

const sent = await supervisor.send(greeter, "greet", { text: "hi" });
if (sent.isErr) {
  println(sent.error, sent.raw?.message);
}
```

Inside a callback, use `ctx.send`:

```typescript
const sent = await ctx.send(other, "ping", { n: 1 });
```

`send` delivers a directed message to one actor. It returns
`Promise<Result<void, ActorErrorCode>>`:

- `Ok` means the message is in a live actor's delivery queue. It does not prove the actor handled it.
- `Err` carries a code such as `unknown_address`, `actor_terminated`, `unknown_node`, `transport_failed`, `auth_failed`, `cluster_mismatch`, `rate_limited`, `send_timeout`, or `delivery_failed`.

The receiving message includes `from`, the sender's address. Reply to it with
`ctx.send(msg.from, ...)` or use `request` when you need a response. See
[Request and Response](./request-response.md).

## Broadcast and directed delivery

- `self.emit(msg, data)` publishes a signal to the actor's subscribers.
- `ctx.send(actor, msg, data)` delivers to another actor's callback.

Use `emit` for progress and status. Use `send` for work addressed to a specific
actor.

## Supervision by address

`link`, `monitor`, and `supervisor.terminateActor` accept an actor handle or an
address:

```typescript
watcher.monitor(target.address);
supervisor.terminateActor(target.address);
```

## Constraints

- An actor without a cluster can address actors on the same supervisor only.
- Actors in different clusters cannot message each other.
- Names are unique per supervisor while the actor is alive.
- Addresses are not authority. Reachability does not grant resource access. See [Capabilities](./capabilities.md).

## Failure modes

| Code | Meaning |
|---|---|
| `unknown_address` | No live actor matches the address |
| `actor_terminated` | The target stopped before delivery |
| `cluster_mismatch` | Sender and target are not in the same cluster, or both are local-only |
| `unknown_node` | No peer is configured for the target node |
| `transport_failed` | The network delivery failed |
| `auth_failed` | The peer rejected the connection or signature |

## Non-goals

- Direct object calls on a remote actor
- Global name discovery across nodes
- Stable addresses for unnamed actors

## See Also

- [Clusters and Transport](./transport.md)
- [Request and Response](./request-response.md)
- [Fan-out and Reduction](./fan-out.md)
