# Messaging

Deliver messages into actors with `receive()`, send outputs out with `send()`, react to lifecycle and message events with `on()`, and enforce deadlines with `SendPolicy`

## Three verbs, zero ambiguity

Every handle (`actor`, `isolate`, `vm`, `wasm`) and every actor body (`self`) shares the exact same mental model:

- **`receive(msg, data?, policy?)`** delivers a message **within** (into that actor's own mailbox).
- **`send(msg, data?, options?)`** sends a message **out to others** (to listeners or to a specific `{ to }` target).
- **`on(event, fn)`** reacts to events (`"msg"`, `"start"`, `"exit"`, `"error"`, `"busy"`, `"idle"`, `"queue"`) and returns an unsubscribe function `() => void`.

| Call | Direction | Returns |
|---|---|---|
| `actor.receive(msg, data?)` | Into an actor (fast path) | `FutureResult<void>` immediately |
| `actor.receive(msg, data, policy)` | Into an actor with `SendPolicy` (`timeout`, `retry`, `delay`, `defer`) | `Promise<FutureResult<void>>` |
| `actor.on("msg" \| "start" \| "exit" \| "error" \| "busy" \| "idle" \| "queue", fn)` | React to actor and pool events | Unsubscribe `() => void` |
| `actor.stats()` | Read live slot, queue, completion, and replacement counts | `PoolStats` |
| `supervisor.on("msg" \| "start" \| "exit" \| "error", fn)` | React to events from all actors on a supervisor | Unsubscribe `() => void` |
| `self.receive(msg, data?)` | Inside an actor, enqueue onto its own mailbox | `FutureResult<void>` immediately |
| `self.send(msg, data?)` | Inside an actor, broadcast out to `on("msg")` listeners | `FutureResult<void>` immediately |
| `self.send(target, msg, data?, policy?)` | Inside an actor, directed to one target actor | `Promise<FutureResult<void>>` |
| `ctx.send(target, msg, data?, policy?)` | Inside an actor, directed to one target actor | `Promise<FutureResult<void>>` |
| `supervisor.send(target, msg, data?, policy?)` | From main thread to one target actor | `Promise<FutureResult<void>>` |
| `supervisor.fanOut(targets, msg, data?, options?)` | Directed across many actors | `Promise<FanOutReport>` |
| `supervisor.use(msg, fn)` | Scoped Tier 2 read from `supervisor.on("msg", ...)` | `FutureResult<R>` |
| `ctx.write(msg, data, { type?, share? })` | Out via shared memory | `Promise<FutureResult<Lock>>` |

`createActor`, `createIsolate`, `createVm`, and `createWasm` expose the exact same handle: `receive(msg, data?, policy?)` delivers work in, `on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", fn)` reacts to events, `stats()` inspects capacity and queue depth, and `stop()` shuts the actor or isolate down.

## Lifecycle, message, and pool events (`on`)

Attach reactive listeners for seven events:

| Event | Payload | When it fires |
|---|---|---|
| `"msg"` | `Message` (`VmMessage` / `WasmMessage`) | Actor or isolate calls `self.send(...)` or `ctx.write(...)` |
| `"start"` | `{ id, address?, startedAt }` | Actor or isolate finishes booting (replays once if attached after start while live) |
| `"error"` | `{ id, address?, error, timestamp }` | Handler throws or isolate reports a runtime error |
| `"exit"` | `{ id, address?, reason, exitedAt }` | Actor or isolate stops or crashes |
| `"busy"` | `PoolStateEvent` (`{ size, busy, idle, queued, maxQueue?, completed, replaced, timestamp }`) | All pool slots become active |
| `"idle"` | `PoolStateEvent` | Every slot becomes free and the queue drains to zero |
| `"queue"` | `PoolStateEvent` | Pool queue depth changes as jobs enqueue or start |

```typescript
import { createSupervisor } from "@nilejs/future";
import { match, println } from "@nilejs/future/fp";

type EmailAlert = { readonly recipient: string; readonly subject: string };

const supervisor = createSupervisor();
const mailer = supervisor.spawn((self, msg) => {
  match(msg, {
    "emails.alert": (m) => {
      const alert = m.data as EmailAlert;
      self.send("emails.sent", { recipient: alert.recipient });
    },
    _: (m) => self.send("emails.error", { reason: m.msg }),
  });
}, { name: "mailer" });

mailer.on("start", (ev) => println("Ready:", ev.address.actor));
mailer.on("msg", (m) => println("Topic:", m.msg, m.data));
mailer.on("error", (ev) => println("Error:", ev.error));
mailer.on("exit", (ev) => println("Exited:", ev.reason));

const ack = mailer.receive("emails.alert", {
  recipient: "oncall@acme.dev",
  subject: "Queue depth high",
} satisfies EmailAlert);

if (ack.isErr) {
  println(ack.category, ack.error);
}
```

## Delivery policies (`SendPolicy`)

Every `receive()` on a handle and every directed `send()` accepts an optional `SendPolicy` inspired by `slang-ts`'s `superPromise`, replacing manual `setTimeout` timers and retry loops:

| Option | Effect |
|---|---|
| `timeout` | Maximum milliseconds before timing out. Stops a hung local actor, VM, or WASM isolate automatically and returns `SEND_TIMEOUT` |
| `retry` | Extra attempts after an initial delivery failure (`retry: 2` runs up to 3 total attempts) |
| `delay` | Wait in milliseconds before sending and between retries |
| `defer` | Wait until an `AbortSignal` fires before sending (accepts `createSignal()` or `superPromise().done`) |

```typescript
import { createSignal } from "@nilejs/future/fp";

// Stop a hung actor automatically if processing exceeds 1 second
await parser.receive("parser.run", { input }, { timeout: 1000 });

// Retry up to 3 times with 150 ms spacing while a supervised actor restarts
await supervisor.send(mailer, "emails.alert", alert, {
  retry: 3,
  delay: 150,
});

// Defer delivery until a readiness signal fires
const ready = createSignal();
const queued = mailer.receive("emails.digest", digest, { defer: ready, timeout: 2000 });
ready.fire();
await queued;
```

## Reactive replies with `msg.from`

Every incoming message carries `msg.from`, the sender's `ActorAddress`. Replies flow back through the same messaging rail using `self.send(msg.from, "reply.topic", payload)` or `ctx.send(msg.from, "reply.topic", payload)`:

```typescript
import type { ActorAddress } from "@nilejs/future";

type OrderPaid = { readonly orderId: string; readonly amountCents: number };
type InvoiceIssued = { readonly orderId: string; readonly invoiceId: string };
type CheckoutStart = { readonly to: ActorAddress };

const billing = supervisor.spawn(async (self, msg) => {
  await match(msg, {
    "orders.paid": async (m) => {
      const order = m.data as OrderPaid;
      await self.send(
        m.from,
        "invoices.issued",
        { orderId: order.orderId, invoiceId: `inv_${order.orderId}` } satisfies InvoiceIssued,
      );
    },
    _: () => {},
  });
}, { name: "billing" });

const checkout = supervisor.spawn(async (self, msg) => {
  await match(msg, {
    "checkout.start": async (m) => {
      const { to } = m.data as CheckoutStart;
      await self.send(to, "orders.paid", { orderId: "ord_7", amountCents: 2500 } satisfies OrderPaid);
    },
    "invoices.issued": (m) => self.send("checkout.done", m.data),
    _: () => {},
  });
}, { name: "checkout" });

checkout.on("msg", (m) => {
  match(m, {
    "checkout.done": (reply) => {
      const issued = reply.data as InvoiceIssued;
      println("Issued invoice:", issued.invoiceId);
    },
    _: () => {},
  });
});

checkout.receive("checkout.start", { to: billing.address });
```

## Pattern matching with `match`

Import `match` from `@nilejs/future/fp` (or from `@nilejs/future`). One function dispatches on:

- **`Message` objects**: dispatches on `msg.msg`, passes the full `Message`, requires a `_` fallback arm.
- **`Result` (`Ok` / `Err`)**: dispatches on `Ok` and `Err`.
- **`Option` (`Some` / `None`)**: dispatches on `Some` and `None`.

Inside serialized worker, VM, and JS WASM callbacks, `ctx.match` and bare `match` are injected automatically.

```typescript
const sent = await supervisor.send("emails.alert", alert, { to: mailer });

match(sent, {
  Ok: () => println("Message queued"),
  Err: (failed) => println(failed.category, failed.error),
});
```

## Message shape

```typescript
type Lock = { readonly boxIndex: number; readonly epoch: number; readonly byteLength?: number };
type ActorAddress = { readonly cluster?: string; readonly node: string; readonly actor: string };

type Message = {
  readonly msg: string;
  readonly type?: "json" | "string" | "binary" | "cbor";
  readonly data?: unknown;
  readonly handle?: Lock;
  readonly from: ActorAddress;
};
```

`from` is always assigned by the runtime. `handle` appears on Tier 2 shared memory messages.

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
| `SEND_TIMEOUT` | Processing or delivery timed out |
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
