# Addressing

Send messages to a specific actor by handle or serializable address

## Addresses

Every actor has a serializable address:

```typescript
type ActorAddress = {
  readonly cluster?: string;
  readonly node: string;
  readonly actor: string;
};
```

- `actor` is the stable name passed to `spawn(source, { name: "greeter" })`. Names are unique per supervisor and survive a supervised restart.
- `node` identifies the supervisor runtime (`createSupervisor({ node: "node-a" })`).
- `cluster` appears on actors bound to a cluster.
- Unnamed actors use their instance identifier, which changes after a restart.

Routing and supervision calls accept either an `ActorRef` handle or an `ActorAddress`. Read an actor's address from `actor.address` or `self.address` whenever you need to store or forward it.

## Directed sending

Pass the target actor handle or address first with `send(target, msg, data?, policy?)`:

```typescript
const greeter = supervisor.spawn(handler, { name: "greeter" });

const sent = await supervisor.send(greeter, "greet", { text: "hi" });
if (sent.isErr) {
  println(sent.category, sent.error);
}
```

Inside an actor body, use `self.send` or `ctx.send`:

```typescript
const sent = await self.send(other, "ping", { n: 1 });
```

`send` returns `Promise<FutureResult<void>>`:

- `Ok` confirms the message entered a live actor queue.
- `Err` carries a human-readable `.error` and a stable `.category`.

Every delivered message carries `msg.from`, the sender's address. Reply by sending back to `msg.from` (`self.send(msg.from, "reply", payload)`). When sending to a remote `{ node, actor }` address from a clustered supervisor or actor, the bound cluster name is inherited automatically. See [Messaging](./messaging.md).

## Broadcast versus directed delivery

- `self.send(msg, data?)` broadcasts messages out to `on("msg", ...)` listeners.
- `self.send(target, msg, data?, policy?)` / `ctx.send(target, msg, data?, policy?)` delivers to one specific actor.
- `self.receive(msg, data?)` enqueues a message within the actor's own mailbox.

## Supervision by address or handle

`link`, `monitor`, and `supervisor.stop` accept an actor handle directly (preferred locally) or a serializable `ActorAddress`:

```typescript
watcher.monitor(target);
supervisor.stop(target);
```

## Error categories

| Category | Meaning |
|---|---|
| `UNKNOWN_ADDRESS` | No live actor matches the address |
| `ACTOR_STOPPED` | The target stopped before delivery |
| `CLUSTER_MISMATCH` | Sender and target are in different clusters, or one is local-only |
| `UNKNOWN_NODE` | No peer is configured for the target node |
| `TRANSPORT_FAILED` | Network delivery failed |
| `AUTH_FAILED` | The peer rejected the connection or message |

## Constraints

- An actor without a cluster addresses actors on the same supervisor only.
- Actors in different clusters cannot message each other.
- Names are unique per supervisor while the actor is alive.
- Reachability does not grant resource access. See [Capabilities](./capabilities.md).

## See Also

- [Messaging](./messaging.md)
- [Clusters and Transport](./transport.md)
- [Fan-out](./fan-out.md)
