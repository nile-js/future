# Messaging

Send messages in and out of actors, handle immediate delivery results, and build reactive request-reply flows

## One call shape

Every messaging call in Future follows `fn(msg, data?, options?)`:

| Call | Direction | Returns |
|---|---|---|
| `actor.receive(msg, data?)` | Into an actor | `FutureResult<void>` immediately |
| `self.send(msg, data?)` | Out to subscribers | `FutureResult<void>` immediately |
| `ctx.send(msg, data, { to })` | Out to one target actor | `Promise<FutureResult<void>>` |
| `supervisor.send(msg, data, { to })` | From main thread to one actor | `Promise<FutureResult<void>>` |
| `supervisor.fanOut(msg, data, { to, ... })` | Out to many actors | `Promise<FanOutReport>` |
| `ctx.write(msg, data, { type?, share? })` | Out via shared memory | `Promise<FutureResult<Lock>>` |

`createVm` and `createWasm` use the exact same handle shape: `receive(msg, data?)` delivers into the isolate, `subscribe(fn)` listens to messages sent out, and `stop()` stops the isolate.

## Immediate delivery acknowledgments

Every `receive` and `send` call returns a `FutureResult<void>` confirming whether delivery succeeded. It confirms delivery to a live actor queue; it does not wait for the actor to finish processing.

```typescript
import { createSupervisor, match, println } from "@nilejs/future";

const supervisor = createSupervisor();
const worker = supervisor.spawn((self, msg) => {
  match(msg, {
    ping: () => self.send("pong", { ok: true }),
    _: (m) => self.send("error", { reason: m.msg }),
  });
}, { name: "worker" });

const ack = worker.receive("ping");
if (ack.isErr) {
  println(ack.category, ack.error);
}
```

## Reactive replies with `msg.from`

Every incoming message carries `msg.from`, the sender's `ActorAddress`. Replies travel through the same messaging layer: send a message back to `{ to: msg.from }`, or broadcast with `self.send` to subscribers.

```typescript
const greeter = supervisor.spawn(async (_self, msg, ctx) => {
  await ctx.match(msg, {
    greet: async (m) => {
      const { name } = m.data as { name: string };
      await ctx.send("greeted", { text: `hi ${name}` }, { to: m.from });
    },
    _: () => {},
  });
}, { name: "greeter" });

const caller = supervisor.spawn(async (self, msg, ctx) => {
  await ctx.match(msg, {
    start: async (m) => {
      const { to } = m.data as { to: typeof greeter.address };
      await ctx.send("greet", { name: "Ada" }, { to });
    },
    greeted: (m) => self.send("done", m.data),
    _: () => {},
  });
}, { name: "caller" });

caller.subscribe((m) => {
  match(m, {
    done: (reply) => println((reply.data as { text: string }).text),
    _: () => {},
  });
});

caller.receive("start", { to: greeter.address });
```

This keeps every actor non-blocking: an actor can keep processing other messages while waiting for a response to arrive in its mailbox.

## Pattern matching with `match`

`match(value, handlers)` handles all three shapes in one import:

- **`Message` objects**: dispatches on `msg.msg`, passes the full `Message` to the matched arm, requires a `_` fallback.
- **`Result` (`Ok` / `Err`)**: dispatches on `Ok` and `Err`.
- **`Option` (`Some` / `None`)**: dispatches on `Some` and `None`.

Inside serialized worker, VM, and JS WASM callbacks, `ctx.match` and bare `match` are injected automatically.

```typescript
const sent = await supervisor.send("greet", { name: "Ada" }, { to: greeter });

match(sent, {
  Ok: () => println("Message queued"),
  Err: (failed) => println(failed.category, failed.error),
});
```

## Message shape

```typescript
type Lock = { readonly boxIndex: number; readonly epoch: number };
type ActorAddress = { readonly cluster?: string; readonly node: string; readonly actor: string };

type Message = {
  readonly msg: string;
  readonly type?: "json" | "string" | "binary" | "cbor";
  readonly data?: unknown;
  readonly handle?: Lock;
  readonly from: ActorAddress;
};
```

`from` is always assigned by the runtime. `handle` appears on shared memory messages.

## Error categories

Every `FutureResult` failure carries a human-readable `.error` string, a stable `.category` string for branching, and `.raw` for diagnostics:

| Category | Meaning |
|---|---|
| `UNKNOWN_ADDRESS` | No live actor matches the target address |
| `ACTOR_STOPPED` | The target actor stopped before delivery |
| `UNKNOWN_NODE` | No peer is configured for the target node |
| `TRANSPORT_FAILED` | Network delivery failed |
| `AUTH_FAILED` | Cluster authentication, allowlist, or capability check failed |
| `CLUSTER_MISMATCH` | Sender and target are in different clusters, or one is local-only |
| `RATE_LIMITED` | The peer rejected the message for exceeding its rate limit |
| `SEND_TIMEOUT` | Delivery timed out waiting for the peer to accept the message |
| `DATA_NOT_FOUND` | The requested data reference is missing or expired |
| `STORE_UNAVAILABLE` | No persistence store is configured on the supervisor |
| `DELIVERY_FAILED` | The payload was invalid, non-serializable, or exceeded size limits |
| `POOL_EXHAUSTED` | No shared memory box was available for the write |
| `INVALID_INPUT` | Arguments or message shape were invalid |
| `ISOLATE_CLOSED` | The VM or WASM isolate is already stopped |

## See Also

- [Addressing](./addressing.md)
- [Shared Memory](./shared-memory.md)
- [Fan-out](./fan-out.md)
- [Clusters and Transport](./transport.md)
