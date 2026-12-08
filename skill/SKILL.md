# @nilejs/future agent skill

Use this skill to write correct TypeScript with `@nilejs/future`: its APIs, messaging patterns, error categories, and conventions.

## What Future is

High-performance actor runtime and task primitives for Typescript, inspired by Erlang (Bun 1.4.5+ and Node.js 22.5+ / 24+):

- **Standalone actors**: `createActor(source, options?)` - isolated actor thread without manual supervisor setup; accepts callback, stringified source, or `{ file }`, plus `{ pool }`
- **Supervised actors**: `createSupervisor().spawn(source, options?)` - managed actors with supervision groups, shared resources, durable state, Tier 2 shared memory, cluster routing, and `{ pool }`
- **Unified isolates**: `createIsolate(source, { type: "wasm" | "vm", ... })` (defaults to `"wasm"`, also exported as `createWasm` and `createVm`) - locked-down WebAssembly sandboxes (JS, Python, `.wasm`) or OS subprocess VMs, both supporting `{ pool }`
- **Persistent sidecars & warm pools**: `pool: true` (size 1 sidecar), `pool: N`, or `pool: { size, maxQueue, timeout, recycleAfter }` across all actors and isolates, with `stats()` and `"busy" | "idle" | "queue"` events
- **Two-tier messaging**: Tier 1 JSON messages + Tier 2 zero-copy shared memory (`ctx.write` + `actor.use` / `ctx.use`)
- **Supervision**: `createGroup({ strategy, retry })`, `link`, `monitor`, `DOWN` notifications
- **Clusters**: `createCluster(config)` over `"socket"` or `"http"` transport, plus cluster `data` references
- **Control & state**: `resources` + `createCapability`, `ctx.task`, `createScheduler`, `createStore` (`bun:sqlite` / `node:sqlite` backing `ctx.state`)
- **Functional utilities**: re-exported under `@nilejs/future/fp` (and root `@nilejs/future`) - `match`, `matchAll`, `Ok`, `Err`, `option`, `safeTry`, `superPromise`, `superRunner`, `println`, etc.

Import actors from `@nilejs/future` and FP helpers from `@nilejs/future/fp`:

```ts
import { createActor, createIsolate, createSupervisor, createCluster } from "@nilejs/future";
import { match, matchAll, Ok, Err, println } from "@nilejs/future/fp";
```

## Core messaging contract

Three verbs, zero inversion: `receive` (deliver within), `send` (send out to others), and `on` (react to `"msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue"` events).

- `actor.receive(msg, data?)`: deliver INTO an actor -> returns `FutureResult<void>` immediately
- `actor.receive(msg, data, { timeout?, retry?, delay?, defer? })`: deliver with a `SendPolicy` -> returns `Promise<FutureResult<void>>` (stops hung actors or auto-replaces hung pool slots on `timeout` and returns `SEND_TIMEOUT`)
- `actor.on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", fn)`: react to actor and pool events -> returns unsubscribe `() => void`
- `actor.stats()`: returns `{ size, busy, idle, queued, maxQueue?, completed, replaced }`
- `supervisor.on("msg" | "start" | "exit" | "error", fn)`: react to events from all actors on the supervisor -> returns `() => void`
- `actor.stop()`: returns `Promise<void>`, stops immediately and reclaims resources (uniform with `isolate.stop()`, `vm.stop()`, `wasm.stop()`)
- `self.receive(msg, data?)`: inside an actor, enqueue a message within its own mailbox -> `FutureResult<void>`
- `self.send(msg, data?)`: inside an actor, broadcast OUT to `on("msg")` listeners -> `FutureResult<void>`
- `self.send(target, msg, data?, policy?)` / `ctx.send(target, msg, data?, policy?)`: inside an actor, directed delivery OUT to another actor (pass full instances locally like `mailer`, or `{ node, actor }` remotely; bound cluster is inherited automatically) -> `Promise<FutureResult<void>>`
- `supervisor.send(target, msg, data?, policy?)`: main-thread directed delivery -> `Promise<FutureResult<void>>`
- `supervisor.fanOut(targets, msg, data?, { dataFor?, concurrency? })`: reactive multi-target dispatch -> `Promise<FanOutReport>`
- `supervisor.use(msg, fn)`: scoped Tier 2 shared-memory read directly from `supervisor.on("msg", ...)` -> `FutureResult<R>`

`createActor`, `createIsolate`, `createVm`, and `createWasm` expose the exact same handle: `receive(msg, data?, policy?)`, `on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", fn)`, `stats()`, `stop()`. For lightweight in-process async work without spawning a worker thread, import `superPromise` and `superRunner` from `@nilejs/future/fp`.

### One actor example

```ts
import { createSupervisor } from "@nilejs/future";
import { match, println } from "@nilejs/future/fp";

type EmailAlert = { readonly recipient: string; readonly subject: string };
type EmailSent = { readonly recipient: string };

const supervisor = createSupervisor();

const mailer = supervisor.spawn((self, msg) => {
  match(msg, {
    "emails.alert": (m) => {
      const alert = m.data as EmailAlert;
      self.send("emails.sent", { recipient: alert.recipient } satisfies EmailSent);
    },
    _: (m) => self.send("emails.error", { reason: m.msg }),
  });
}, { name: "mailer" });

mailer.on("msg", (msg) => {
  match(msg, {
    "emails.sent": (m) => {
      const sent = m.data as EmailSent;
      println("Delivered to:", sent.recipient);
    },
    _: (m) => println("unknown:", m.msg),
  });
});

const ack = mailer.receive("emails.alert", {
  recipient: "oncall@acme.dev",
  subject: "Checkout latency spike",
} satisfies EmailAlert);

if (ack.isErr) {
  println(ack.category, ack.error);
}
```

### Reactive request-reply between actors

```ts
type OrderPaid = { readonly orderId: string; readonly amountCents: number };
type InvoiceIssued = { readonly orderId: string; readonly invoiceId: string };
type CheckoutStart = { readonly to: ActorAddress };

const billing = supervisor.spawn(async (self, msg) => {
  await match(msg, {
    "orders.paid": async (m) => {
      const order = m.data as OrderPaid;
      await self.send(
        "invoices.issued",
        { orderId: order.orderId, invoiceId: `inv_${order.orderId}` } satisfies InvoiceIssued,
        { to: m.from },
      );
    },
    _: () => {},
  });
}, { name: "billing" });

const checkout = supervisor.spawn(async (self, msg) => {
  await match(msg, {
    "checkout.start": async (m) => {
      const { to } = m.data as CheckoutStart;
      await self.send("orders.paid", { orderId: "ord_1", amountCents: 4900 } satisfies OrderPaid, { to });
    },
    "invoices.issued": (m) => self.send("checkout.done", m.data),
    _: () => {},
  });
}, { name: "checkout" });

checkout.receive("checkout.start", { to: billing.address });
```

## Unified `match`

`match(value, handlers)` from `@nilejs/future/fp` (and root `@nilejs/future`) dispatches on:

- `Result` (`Ok` / `Err`)
- `Option` (`Some` / `None`)
- `Message` (tag keys + required `_` fallback)

Inside serialized actor, VM, and JS WASM callbacks, `match` and `ctx.match` are injected automatically.

## Error handling (`FutureResult` & `FutureErrorCategory`)

Operations return `FutureResult<T>`. On failure (`result.isErr`):

- `result.error` is a plain-language human message
- `result.category` is a stable `UPPER_SNAKE_CASE` string (branch on this, never on `.error` text)
- `result.raw` holds `{ category, message }`

Categories:
`UNKNOWN_ADDRESS`, `ACTOR_STOPPED`, `UNKNOWN_NODE`, `TRANSPORT_FAILED`, `AUTH_FAILED`, `CLUSTER_MISMATCH`, `RATE_LIMITED`, `SEND_TIMEOUT`, `DATA_NOT_FOUND`, `STORE_UNAVAILABLE`, `DELIVERY_FAILED`, `POOL_EXHAUSTED`, `INVALID_INPUT`, `ISOLATE_CLOSED`.

Always check `isOk` / `isErr` (or `match(result, { Ok, Err })`) before reading `.value` (including `ctx.state.get`, `ctx.write`, `ctx.data.get`, `actor.use`).

## Shared memory (Tier 2)

For local payloads >= 64 KB or 1-to-many local reads, write once and read with `use()` so boxes are always released:

```ts
type ReportPayload = { readonly rows: readonly number[] };

// Inside actor
const written = await ctx.write("reports.ready", { rows: [1, 2, 3] }, { share: "owner" });

// On main thread (or inside another authorized actor with ctx.use)
const rows = actor.use(msg, (reader) => (reader.json() as ReportPayload).rows);
// For binary data: reader.raw() is zero-copy inside use(); reader.binary() returns an owned copy.
```

Share policies: `"owner"` (default), `"group"`, `"linked"`, or `readonly ActorId[]`.

## Isolates (`createIsolate`, `createVm`, `createWasm`), pools & `{ file }` sources

All actors and isolates accept an inline callback, a stringified handler source, or `{ file: "./path" }`, plus optional `{ pool }`:

```ts
const actor = createActor({ file: "./workers/job.ts" }, { pool: 4 });
const vm = createIsolate({ file: "./workers/untrusted.ts" }, { type: "vm", pool: true });
const py = createIsolate({ file: "./workers/stats.py" }, { type: "wasm" }); // infers runtime: "python"
```

WASM permissions are deny-by-default:

```ts
const py = createWasm(
  { file: "./workers/report.py" },
  {
    permissions: {
      network: false,
      env: { MODE: "batch" },
      fs: {
        "/input.csv": "./data/input.csv",                  // copy-on-write
        "/out": { path: "./reports", syncOnClose: true },  // writes back on stop()
      },
    },
    timeoutMs: 10_000,
  },
);
```

Python guest handlers define `def on_message(self, msg, ctx):` and call `self.send("tag", data)`, `self.receive("tag", data)`, or `ctx.stop()`.

## Clusters, supervision, resources, tasks, scheduling, persistence

- **Clusters**: `createCluster({ name, transport: "socket" | "http", listen, peers, secret })` (secret >= 16 bytes; nested `transport` / `auth` also accepted). Bind via `createSupervisor({ node, cluster })`; remote `{ node, actor }` targets inherit the bound cluster automatically.
- **Supervision**: `supervisor.createGroup({ strategy: "one-for-one" | "one-for-all" | "rest-for-one", retry })`, `actor.link(other)`, `actor.monitor(other)`, `actor.on("exit", ...)`, `actor.on("error", ...)`, `group.stopAll()`, `supervisor.stop(target)`.
- **Resources & capabilities**: declare `resources` on `createSupervisor` as plain functions (`get: (args) => ...`) or `{ input?, output?, handler }` (optional Zod v4 schemas; `release()` hooks run on `supervisor.shutdown()` after actors stop); enable `capabilities: { enforce: true }` and pass `createCapability({ resource, methods, maxUses, expiresAt })` at spawn. Share/transfer/extend via `ctx.capabilities`.
- **Tasks**: `ctx.task(name, (signal) => ..., { timeout, retry })` emits `"task-settled"` to `actor.on("msg", ...)` listeners; cancel with `ctx.stopTask(name)`.
- **Data refs**: `supervisor.data.put(value, { ttlMs })` / `ctx.data.get(ref)` (requires a cluster).
- **Scheduling**: `createScheduler()` -> `every(msOrDuration, fn)` (e.g. `"5s"`, `"1m"`, or ms), `at(when, fn)`, `cron(expr, fn, { timezone })`, `stop()`.
- **Persistence**: `createStore("./future.db")` (or `{ path }`) -> `createSupervisor({ node, store })` -> `ctx.state.get/set/delete/keys` (returns `FutureResult`).

## Conventions agents should follow

- Inline actor and VM callbacks are serialized: never capture outer scope variables inside them. Pass data in messages or use `{ file }`.
- Declare named types (`type EmailAlert = ...`) and cast `m.data as EmailAlert` rather than inline object type assertions.
- Always include a `_` fallback arm when matching `Message` objects.
- Prefer `actor.use(msg, fn)` / `ctx.use(msg, fn)` over manual `read` + `release`.
- Branch on `result.category` (UPPER_SNAKE_CASE string), not on `result.error` text.
- Keep warm pools of workers/WASM isolates rather than spawning per request.
- Clean up resources in tests and scripts: `await supervisor.shutdown()`, `await cluster.close()`, `await vm.stop()`, `await wasm.stop()`, `store.close()`, `scheduler.stop()`.
