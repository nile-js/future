# Future

High-performance actor runtime and task primitives for Typescript, inspired by Erlang.

## Install

```bash
bun add @nilejs/future
# or
pnpm add @nilejs/future
```

One install pulls in everything required to run actors, isolates, pools, clusters, scheduling, and persistence. Runs on Bun 1.4.5+ and Node.js 22.5+ (Node.js 24+ recommended), with TypeScript 5.9.3 or newer.

Functional and async helpers from `slang-ts` such as `match`, `Ok`, `Err`, `safeTry`, `superPromise`, and `superRunner` are re-exported under `@nilejs/future/fp` as well as from the root package:

```typescript
import { createActor, createIsolate, createSupervisor } from "@nilejs/future";
import { match, Ok, Err, safeTry, superPromise, superRunner } from "@nilejs/future/fp";
```

## Why Future?

### Hanging code

Standard JavaScript cannot stop a stalled function. An infinite loop, a runaway regex, or a wedged parser freezes your event loop and holds memory forever. `AbortController` only stops your caller from waiting while the stalled code keeps burning CPU in the background.

```typescript
// Problem: AbortController cancels the wait, yet the loop keeps freezing the server
const controller = new AbortController();
setTimeout(() => controller.abort(), 1000);

function parseUntrustedInput(input: string): string {
  while (true) {
    // Blocks the main event loop indefinitely
  }
}
```

Future runs every actor in its own isolated worker thread with its own heap and mailbox. Passing `{ timeout }` stops a hung actor automatically, frees its thread and memory in roughly 1 ms, and leaves your main server responsive.

```typescript
// Solution: enforce a 1 second execution timeout directly on receive()
import { createActor } from "@nilejs/future";

// Runs in its own isolated thread, separate from your main event loop
const parser = createActor(() => {
  while (true) {
    // Hung work stays isolated here
  }
});

// Stops the hung actor automatically after 1 second and returns SEND_TIMEOUT
const ack = await parser.receive("parser.run", { input: "..." }, { timeout: 1000 });
```

### Untrusted plugins and non-JavaScript runtimes

Running user plugins or Python scripts inside your main process risks crashing your server or leaking host secrets from `process.env` and the local filesystem.

```typescript
// Problem: user code inside the host process can read secrets or crash your runtime
const plugin = new Function("input", userCode);
plugin(payload); // Runs with full access to host globals and memory
```

Future gives you locked-down sandboxes via `createIsolate(source, { type: "wasm" | "vm" })` (or directly via `createWasm` and `createVm`). WebAssembly isolates run JavaScript, Python, or compiled `.wasm` binaries with network, filesystem, and host environment denied by default. OS process VMs (`type: "vm"`) run untrusted JavaScript in a dedicated subprocess.

```typescript
// Solution: isolate Python or JS inside a locked-down WASM sandbox
import { createIsolate } from "@nilejs/future";
import { println } from "@nilejs/future/fp";

type ScoreResult = { readonly mean: number };

// Load handler from a file with network and filesystem explicitly disabled
const scorer = createIsolate({ file: "./workers/anomaly-score.py" }, {
  type: "wasm",
  permissions: { network: false, fs: false, env: { MODE: "strict" } },
});

// React to messages coming out of the sandbox
scorer.on("msg", (msg) => {
  if (msg.msg === "analytics.scored") {
    println("Score:", (msg.data as ScoreResult).mean);
  }
});

// Stop the sandbox automatically if scoring stalls past 5 seconds
await scorer.receive("analytics.score", { values: [12, 18, 24] }, { timeout: 5000 });
```

### Cascading crashes

An unhandled failure in one background stage often leaves pipelines half-alive or takes down the entire server process.

```typescript
// Problem: one uncaught crash halts the pipeline with no recovery
async function runStage(batch: readonly string[]): Promise<void> {
  if (batch.length === 0) throw new Error("Empty batch");
}
```

Future groups related actors under Erlang supervision teams. When one stage crashes, the manager restarts only the failed actor, restarts every dependent actor after it, or restarts the whole team with backoff.

```typescript
// Solution: automatic restart with exponential backoff
import { createSupervisor } from "@nilejs/future";

const supervisor = createSupervisor();

// rest-for-one restarts the failed employee plus anyone downstream in the chain
const pipeline = supervisor.createGroup({
  strategy: "rest-for-one",
  retry: { max: 5, backoff: "exponential", delayMs: 100 },
});

const ingest = pipeline.spawn(ingestHandler, { name: "ingest" });
const enrich = pipeline.spawn(enrichHandler, { name: "enrich" });
```

### Copying overhead on large payloads

Passing megabytes of reports, embeddings, or binary frames between threads copies bytes repeatedly, inflating latency and CPU usage as reader count grows.

```typescript
// Problem: sending a 1 MB buffer to 4 workers copies 4 MB on every round
for (const worker of workers) {
  worker.postMessage(oneMegabyteBuffer);
}
```

Future writes large local payloads once into immutable Tier 2 shared memory boxes. Authorized actors read the exact same bytes zero-copy inside `use()`, which releases the box automatically afterward.

```typescript
// Solution: write once into shared memory, read zero-copy across the team
const writer = pipeline.spawn(async (_self, _msg, ctx) => {
  // Writes once into a shared box readable by every actor in this group
  await ctx.write("embeddings.ready", largeBuffer, { share: "group" });
});

const reader = pipeline.spawn((self, msg, ctx) => {
  if (msg.msg === "embeddings.ready") {
    // raw() reads the shared bytes directly; use() releases the box when done
    const firstByte = ctx.use(msg, (box) => box.raw()[0]);
    if (firstByte.isOk) self.send("embeddings.done", { byte: firstByte.value });
  }
});
```

### Distributed compute and agent swarms

Running distributed compute such as a swarm of AI agents across multiple machines usually forces a rewrite around message brokers, custom HTTP servers, and fragile glue code diverging completely from your local setup.

```typescript
// Problem: local agents and remote machines require two different APIs
await localAgent.run(task);
await fetch("https://worker-b.internal/rpc", { method: "POST", body: JSON.stringify(task) });
```

Future lets you declare a cluster once over `socket` or `http` transport. After binding your supervisor, the exact same `send`, `receive`, and `fanOut` calls route seamlessly to local threads or remote nodes across your swarm.

```typescript
// Solution: one actor API across local threads and remote swarm nodes
import { createCluster, createSupervisor } from "@nilejs/future";

const swarm = createCluster({
  name: "agent-swarm",
  transport: "socket",
  listen: { port: 4700 },
  peers: { "node-b": "ws://10.0.0.2:4701" },
  secret: clusterSecret,
});

// Bind the cluster once; local and remote actors now share one routing surface
const supervisor = createSupervisor({ node: "node-a", cluster: swarm });

await supervisor.fanOut([localAgent, remoteAgentB], "agents.research", { prompt: "Audit Q4 filings" }, {
  concurrency: 4,
});
```

## Key Concepts

### Message passing

In shared-memory concurrency, multiple threads edit the same whiteboard at once, forcing locks everywhere and risking race conditions or deadlocks. Message passing builds on the opposite rule: nobody touches another worker's desk. To communicate, you drop an immutable memo into someone's inbox tray, and they process one memo at a time. Ownership stays clear, and shared-state races disappear by construction.

### Concurrency

Concurrency means organizing independent streams of work so they make progress side by side without blocking each other. When every employee works in their own room with their own memory, a slow calculation, a network stall, or a crash in one room never freezes or corrupts anyone else.

### Actors and Supervisors

Picture a well-run office:

- **Supervisor (the coordinator / manager):** hires employees, routes memos between desks, holds the shared office equipment (`resources`) and access badges (`capabilities`), and automatically replaces employees who crash.
- **Actor (an employee in a private office):** owns private desk state, an inbox tray (mailbox), and a job description (handler). Nobody reaches onto their desk directly.
- **Supervision group (a team):** defines what the manager does if a teammate fails: restart only them (`one-for-one`), restart everyone downstream in the workflow (`rest-for-one`), or reset the whole team (`one-for-all`).
- **Cluster (branch offices):** connects coordinators across machines over `socket` or `http` so memos travel across rooms or across cities with the same API.

### Three verbs, zero ambiguity

Every handle (`actor`, `isolate`, `vm`, `wasm`) and every actor body (`self`) shares the exact same direction:

- **`receive(msg, data?, policy?)`** delivers a memo **within** into an actor's own inbox (`actor.receive(...)` from outside, `self.receive(...)` to queue follow-up work for yourself inside).
- **`send(target, msg, data?, policy?)` / `self.send(msg, data?)`** sends a memo **out to others**. Pass an actor handle or address first for directed delivery (`supervisor.send(mailer, "emails.alert", alert)`, `self.send(msg.from, "reply", data)`), or a topic string on `self.send("emails.sent", data)` to broadcast to `on("msg")` listeners. Remote `{ node, actor }` addresses inherit the supervisor's bound cluster automatically.
- **`on(event, fn)`** reacts to lifecycle, message, and pool events (`"msg"`, `"start"`, `"exit"`, `"error"`, `"busy"`, `"idle"`, `"queue"`) and returns an unsubscribe function.

### Actors, Isolates, and Pools

All runtimes share the exact same `receive`, `on`, `stats`, and `stop` handle, and all accept an inline callback, a stringified handler, or `{ file: "./handler.ts" }`:

- **Standalone Actor (`createActor`):** one isolated actor thread with zero supervisor boilerplate. Add `{ pool: true }` for a persistent background sidecar or `{ pool: 4 }` for a warm self-healing pool.
- **Supervised Actor (`supervisor.spawn`):** an actor managed by a coordinator for supervision teams, shared resources, durable state, zero-copy shared memory, and cluster routing. Also accepts `{ pool }`.
- **Unified Isolate (`createIsolate`):** locked-down WebAssembly (`type: "wasm"`, default, via `createWasm`) for JS, Python, or `.wasm` binaries, or a dedicated OS subprocess (`type: "vm"`, via `createVm`) for strict OS memory ceilings. Also accepts `{ pool }`.

### Persistent sidecars and warm pools (`pool`)

Pass `pool` to `createActor`, `supervisor.spawn`, `group.spawn`, `createIsolate`, `createVm`, or `createWasm`:

- `pool: true`: persistent single-instance sidecar (`size: 1`) with bounded FIFO queueing and auto-healing on crash or timeout.
- `pool: 4`: warm pool of 4 instances load-balanced automatically.
- `pool: { size, maxQueue, timeout, recycleAfter }`: full control over queue backpressure (`POOL_EXHAUSTED`), default per-job timeout, and automatic rotation after `N` jobs.

```typescript
import { createActor } from "@nilejs/future";
import { println } from "@nilejs/future/fp";

type ThumbJob = { readonly imageId: string };

const thumbs = createActor(
  async (self, msg) => {
    const job = msg.data as ThumbJob;
    self.send("thumbs.done", { imageId: job.imageId });
  },
  { pool: { size: 4, maxQueue: 200, timeout: 5000 } },
);

thumbs.on("busy", (s) => println("All slots busy, queued:", s.queued));
thumbs.on("idle", (s) => println("Pool idle, completed:", s.completed));
thumbs.on("queue", (s) => println("Queue depth:", s.queued));

await thumbs.receive("thumbs.resize", { imageId: "img_1" } satisfies ThumbJob, { timeout: 5000 });
println(thumbs.stats()); // { size: 4, busy: 0, idle: 4, queued: 0, maxQueue: 200, completed: 1, replaced: 0 }
```

### Pattern matching

Import `match` and `matchAll` from `@nilejs/future/fp`. One `match` function dispatches on `Message`, `Result`, and `Option`. Every `Message` match requires a `_` fallback arm so unknown topics are always handled explicitly.

```typescript
import { match, matchAll, Ok, println } from "@nilejs/future/fp";

type DeliveryStatus = "queued" | "sent" | "bounced";
const status: DeliveryStatus = "sent";

// matchAll dispatches on primitives; `_` ensures every value is covered
const summary = matchAll(status, {
  queued: () => "Waiting in outbound queue",
  sent: () => "Delivered to recipient",
  bounced: () => "Delivery rejected",
  _: () => "Unknown status",
});

// match dispatches on Result, Option, and Message with one function
const label = match(Ok(summary), {
  Ok: (ok) => ok.value,
  Err: (err) => `Failure: ${err.error}`,
});

println(label);
```

## Constraints

Know these boundaries upfront before designing your actors:

- **No outer-scope capture:** inline actor and isolate handlers run in separate threads or processes and cannot read outer variables. Pass data in messages, expose host services through `ctx.resources`, or load a module with `{ file }`.
- **Cloneable payloads:** Tier 1 messages must be structured-cloneable; remote cluster messages serialize as JSON.
- **Local-only shared memory:** Tier 2 shared memory boxes stay inside one runtime; use Data References (`data.put` / `data.get`) for large JSON values across a cluster.
- **Hard memory ceilings:** Node.js worker threads enforce `resourceLimits`, while Bun 1.4 does not enforce per-worker heap caps; use `createIsolate(source, { type: "wasm" })` or `createIsolate(source, { type: "vm" })` when a strict cross-runtime memory boundary is required.
- **WASM sandbox paths:** WASM isolates relay messages as JSON and anchor virtual sandbox files inside `/workspace`.
- **Supervisor-scoped restarts:** supervision teams and `DOWN` notifications operate within one supervisor node.

## Choose by what you want to solve

| If you want to... | Use | Module guide |
|---|---|---|
| Run one isolated actor without a supervisor | `createActor(source, options?)` | [Architecture](./docs/architecture.md) |
| Run a persistent background sidecar or warm pool | `createActor(source, { pool: true \| N \| config })` or `{ pool }` on `spawn` / `createIsolate` | [Architecture](./docs/architecture.md) |
| Coordinate supervised actors with groups and resources | `createSupervisor().spawn(source, options?)` | [Supervision](./docs/supervision.md) |
| Deliver messages with timeout, retry, delay, or defer | `actor.receive(msg, data, policy)` and `actor.on(event, fn)` | [Messaging](./docs/messaging.md) |
| Deliver to a specific actor by handle or address | `supervisor.send(mailer, "topic", data)` or `self.send(msg.from, "reply", data)` | [Addressing](./docs/addressing.md) |
| Dispatch work across many actors with bounded concurrency | `supervisor.fanOut([a, b], "topic", data, { concurrency })` | [Fan-out](./docs/fan-out.md) |
| Share large buffers or payloads locally with zero copy | `ctx.write("topic", data, { share })` and `supervisor.use(msg, fn)` / `actor.use(msg, fn)` | [Shared Memory](./docs/shared-memory.md) |
| Match `Message`, `Result`, or `Option` with one function | `match(value, handlers)` from `@nilejs/future/fp` | [Messaging](./docs/messaging.md) |
| Run lightweight in-process async tasks with retries | `superPromise` and `superRunner` from `@nilejs/future/fp` | [Tasks](./docs/tasks.md) |
| Isolate untrusted JS, Python, or `.wasm` with opt-in permissions | `createIsolate(source, { type: "wasm", ... })` or `createWasm(source, options)` | [WASM Isolates](./docs/wasm.md) |
| Run untrusted JS in a dedicated OS process | `createIsolate(source, { type: "vm" })` or `createVm(source)` | [Architecture](./docs/architecture.md) |
| Connect actors across machines over `socket` or `http` | `createCluster(config)` | [Clusters & Transport](./docs/transport.md) |
| Pass large JSON values across a cluster by reference | `supervisor.data.put(value)` and `ctx.data.get(ref)` | [Data References](./docs/data.md) |
| Restart crashed actors automatically with backoff | `supervisor.createGroup({ strategy, retry })` | [Supervision](./docs/supervision.md) |
| Restrict which host services an actor may call | `resources` and `createCapability(...)` | [Resources](./docs/resources.md) & [Capabilities](./docs/capabilities.md) |
| Run named async computations owned by an actor | `ctx.task(name, executor, options)` | [Tasks](./docs/tasks.md) |
| Run periodic, delayed, or cron work | `createScheduler()` | [Scheduling](./docs/scheduling.md) |
| Keep durable actor state across restarts | `createStore("./future.db")` and `ctx.state` | [Persistence](./docs/persistence.md) |
| Monitor runtime latency, memory pool, and actor counts | `diagnostics` and `getDiagnostics()` | [Diagnostics](./docs/diagnostics.md) |

## Your first actor

An actor receives memos via `receive()`, pushes outputs out with `self.send()`, and notifies callers through `on("msg" | "start" | "exit" | "error", fn)`. Every fallible call returns a `FutureResult<T>` with a stable `.category` and plain-English `.error`.

```typescript
import { createActor } from "@nilejs/future";
import { match, println } from "@nilejs/future/fp";

/** Incoming topic payload for `"emails.alert"`. */
type EmailAlert = { readonly recipient: string; readonly subject: string };
/** Outbound confirmation payload for `"emails.sent"`. */
type EmailSent = { readonly recipient: string; readonly deliveredAt: number };

// Run an isolated actor named "mailer" without creating a supervisor manually
const mailer = createActor((self, msg) => {
  match(msg, {
    "emails.alert": (m) => {
      const alert = m.data as EmailAlert;
      // Send outcome out to listeners
      self.send("emails.sent", { recipient: alert.recipient, deliveredAt: Date.now() } satisfies EmailSent);
    },
    _: (m) => self.send("emails.error", { reason: `Unknown topic: ${m.msg}` }),
  });
}, { name: "mailer" });

// React to actor lifecycle and outbound messages
mailer.on("start", (ev) => println("Ready:", ev.address.actor));
mailer.on("msg", (m) => println("Out:", m.msg, m.data));
mailer.on("exit", (ev) => println("Stopped:", ev.reason));

// Drop a memo into the actor's inbox; returns an immediate FutureResult ack
const ack = mailer.receive("emails.alert", {
  recipient: "oncall@acme.dev",
  subject: "Checkout latency spike",
} satisfies EmailAlert);

if (ack.isErr) println(ack.category, ack.error);
await mailer.stop();
```

Use `createSupervisor()` when coordinating multiple actors with restart teams, shared services, durable state, or clusters. Full messaging and reactive reply patterns live in [docs/messaging.md](./docs/messaging.md).

## Delivery policies

Every `actor.receive()`, `vm.receive()`, `wasm.receive()`, `supervisor.send()`, and `ctx.send()` accepts an optional `SendPolicy` (`timeout`, `retry`, `delay`, `defer`) inspired by `slang-ts`'s `superPromise`, removing manual `setTimeout` timers and retry loops.

```typescript
import { createSignal } from "@nilejs/future/fp";

// Stop a hung actor automatically if processing exceeds 1 second
await parser.receive("parser.run", { input }, { timeout: 1000 });

// Retry up to 3 times with 150 ms spacing while a named actor restarts
await supervisor.send(mailer, "emails.alert", alert, { retry: 3, delay: 150 });

// Wait until a readiness signal fires before delivering
const ready = createSignal();
const queued = mailer.receive("emails.digest", digest, { defer: ready, timeout: 2000 });
ready.fire();
await queued;
```

See [docs/messaging.md](./docs/messaging.md) for full `SendPolicy` rules and error categories.

## Shared services and permissions

Because inline actors run on separate threads, outer variables are never captured. Keep database pools, mail clients, and secrets on the coordinator under `resources`, and issue scoped `capabilities` badges to control which actors may call which methods.

```typescript
import { createCapability, createSupervisor } from "@nilejs/future";
import { z } from "zod";

type DeliverInput = { readonly recipient: string; readonly subject: string };
type DeliverOutput = { readonly messageId: string };

const supervisor = createSupervisor({
  resources: {
    mailer: {
      deliver: {
        input: z.object({ recipient: z.string(), subject: z.string() }),
        output: z.object({ messageId: z.string() }),
        handler: async (raw) => {
          const input = raw as DeliverInput;
          return { messageId: await smtpClient.deliver(input.recipient, input.subject) } satisfies DeliverOutput;
        },
      },
      // Called internally by supervisor.shutdown() after all actors stop
      release: async () => { await smtpClient.close(); },
    },
  },
  capabilities: { enforce: true },
});

// Scoped badge: allows only mailer.deliver, up to 100 calls
const sendCap = createCapability({ resource: "mailer", methods: ["deliver"], maxUses: 100 });

const alerts = supervisor.spawn(async (self, msg, ctx) => {
  if (msg.msg === "emails.alert") {
    const sent = (await ctx.resources.mailer.deliver(msg.data)) as DeliverOutput;
    self.send("emails.sent", sent);
  }
}, { name: "alerts", capabilities: [sendCap] });
```

See [docs/resources.md](./docs/resources.md) for boundary validation and `release` cleanup guarantees, and [docs/capabilities.md](./docs/capabilities.md) for sharing, transferring, and narrowing authority.

## Two message rails: Tier 1 and Tier 2

Small control signals travel over Tier 1 (`receive`, `send`). Large local payloads write once into immutable Tier 2 shared memory boxes via `ctx.write()`, then read zero-copy inside `use()`, which always releases the box afterward.

```typescript
type SalesReport = { readonly region: string; readonly rows: readonly number[] };

const exporter = supervisor.spawn(async (_self, msg, ctx) => {
  if (msg.msg === "reports.generate") {
    const report: SalesReport = { region: "eu-west", rows: Array.from({ length: 50_000 }, (_, i) => i) };
    // Writes once into shared memory; listeners receive a lightweight handle
    await ctx.write("reports.ready", report, { share: "owner" });
  }
}, { name: "exporter" });

exporter.on("msg", (msg) => {
  if (msg.msg === "reports.ready") {
    // use() decodes the box and releases it automatically on return or throw
    const count = exporter.use(msg, (box) => (box.json() as SalesReport).rows.length);
    if (count.isOk) println("Rows exported:", count.value);
  }
});

exporter.receive("reports.generate");
```

| Workload | Best rail | Rationale |
|---|---|---|
| Signals and commands under 64 KB | **Tier 1** (`receive`, `send`) | Lowest latency around 61 us p50 and routes across cluster nodes |
| Local payloads 64 KB and above | **Tier 2** (`ctx.write` + `use()`) | Avoids copying overhead; at 1 MB `use().raw()` is 11.9x faster than Tier 1 (`180 us` p50, `5,375 ops/sec`) |
| One writer to many local readers | **Tier 2** (`share: "group"` + `ctx.use()`) | Written once, read concurrently; 9.5x faster than Tier 1 across 4 readers |
| Large JSON values across machines | **Data References** (`data.put` / `data.get`) | Shared memory stays local; references pass a tiny pointer across nodes |

Full shared memory details live in [docs/shared-memory.md](./docs/shared-memory.md).

## Everyday async tasks: SuperPromise and SuperRunner

Not every async call needs a separate worker thread. For everyday in-process I/O such as HTTP calls or database reads, import `superPromise` and `superRunner` from `@nilejs/future/fp`.

### SuperPromise

`superPromise` wraps one async task with `timeout`, `retry`, `delay`, `defer`, and an `AbortSignal`. It starts lazily when awaited and always resolves to `Ok` or `Err` without rejecting.

```typescript
import { superPromise, println } from "@nilejs/future/fp";

type Account = { readonly id: string; readonly tier: string };

// 3 second timeout per attempt, up to 2 retries with 250 ms wait
const account = await superPromise(
  async (signal: AbortSignal): Promise<Account> => {
    const res = await fetch("https://api.acme.dev/accounts/acc_1", { signal });
    if (!res.ok) throw new Error("Could not load account");
    return (await res.json()) as Account;
  },
  { timeout: 3000, retry: 2, delay: 250 },
);

if (account.isOk) println("Tier:", account.value.tier);
else println("Failed:", account.error);
```

### SuperRunner

`superRunner` runs multiple `superPromise` tasks in `all` (fail-fast parallel), `sequence` (ordered), or `race` (first `count` winners while aborting the rest).

```typescript
import { superPromise, superRunner, println } from "@nilejs/future/fp";

const profile = superPromise(async () => "Ada", { timeout: 2000 });
const unreadAlerts = superPromise(async () => 4, { timeout: 2000 });

// Runs in parallel; aborts remaining tasks immediately if any one fails
const dashboard = superRunner({ type: "all", runners: { profile, unreadAlerts } });

const loaded = await dashboard.start();
if (loaded.isOk) println(loaded.value); // { profile: "Ada", unreadAlerts: 4 }
```

Use `superPromise` and `superRunner` for cooperative in-process I/O, and reach for Future actors (`createActor`, `supervisor.spawn`, `createIsolate`) when you need thread isolation, hard termination of CPU hangs, warm pools, supervision teams, or multi-node clusters.

## Performance benchmarks and recommendations

Measured on Linux x86_64 with 4 vCPUs, 15 GiB RAM, and Bun 1.4.5. Run `bun run bench` to measure on your own hardware.

### Startup time to first message and memory use

| Actor or isolate type | Average | p50 | p99 | Memory |
|---|---:|---:|---:|---:|
| Worker actor, inline | 38.4 ms | 31.4 ms | 109.2 ms | 3.5 MB RSS per actor |
| Worker actor, `{ file }` | 31.8 ms | 31.5 ms | 34.7 ms | 3.5 MB RSS per actor |
| `createVm`, OS subprocess | 20.8 ms | 20.4 ms | 24.7 ms | Separate OS process |
| `createWasm`, compiled `.wasm` binary | 45.2 ms | 41.7 ms | 67.9 ms | Sandbox linear memory |
| `createWasm`, Python or EdgeJS | 2.7 s / 4.6 s | - | - | Sandbox linear memory |

Running 32 concurrent workers uses 112 MB RSS total and releases every OS thread and file descriptor back to baseline on `shutdown()`.

### Warm messaging, Tier 1 vs Tier 2, and local vs remote

| Workload | Average | p50 | p99 | Throughput |
|---|---:|---:|---:|---:|
| Worker Tier 1 round trip | 73 us | 61 us | 508 us | 13,664 ops/sec |
| Worker Tier 1 burst of 1,000 signals | 4.83 ms | 4.65 ms | 7.42 ms | 207,000 msgs/sec |
| `createVm` warm round trip | 51 us | 41 us | 252 us | 19,519 ops/sec |
| Tier 1 `self.send` 1 MB binary, 1 to 1 | 2.25 ms | 2.14 ms | 3.18 ms | 445 ops/sec |
| **Tier 2 `ctx.write` + `use().raw()` 1 MB binary, 1 to 1** | **186 us** | **180 us** | **750 us** | **5,375 ops/sec** |
| Tier 1 `fanOut` 1 MB binary, 1 writer to 4 readers | 7.09 ms | 6.72 ms | 12.68 ms | 141 ops/sec |
| **Tier 2 `share: "group"` 1 MB binary, 1 writer to 4 readers** | **826 us** | **708 us** | **1.99 ms** | **1,210 ops/sec** |
| Ephemeral spawn per job, 24 jobs at 4 concurrent | 419 ms | 416 ms | 437 ms | 2 batches/sec |
| **Warm worker pool of 4 actors, 24 jobs** | **1.42 ms** | **1.31 ms** | **2.64 ms** | **706 batches/sec** |
| Local worker-to-worker round trip, 100 B | 285 us | 236 us | 1.03 ms | 3,504 ops/sec |
| Remote `socket` round trip, 100 B | 847 us | 778 us | 1.77 ms | 1,181 ops/sec |
| Remote `socket` `fanOut`, 4 targets | 200 us | 125 us | 1.09 ms | 5,000 ops/sec |
| Remote `http` round trip, 100 B | 728 us | 675 us | 1.36 ms | 1,373 ops/sec |
| Remote `http` `fanOut`, 4 targets | 1.18 ms | 871 us | 4.66 ms | 851 ops/sec |
| Hung worker `stop()` kill latency | - | 1.13 ms | - | 0.20 ms main loop lag |

### Recommendations by scenario

- **High-frequency short jobs:** Keep a warm pool of long-lived actors with `{ pool: 4 }` sized to your CPU cores (317x faster and 43x less CPU than spawning per job).
- **Large local payloads at 64 KB and above:** Use Tier 2 `ctx.write` with `use(msg, (r) => r.raw())`, and size `memory.poolSize` to at least your peak concurrent writers.
- **Untrusted plugins or Python workloads:** Keep `createIsolate(source, { type: "wasm", pool: true })` sandboxes warm and reuse them across messages.
- **Strict OS memory limits for untrusted JavaScript:** Use `createIsolate(source, { type: "vm" })` (or `createVm`) for an OS process boundary.
- **Multi-node agent swarms and frequent fan-out:** Use `socket` transport (5.9x higher fan-out throughput than `http`). Use `http` for simple one-shot cross-node sends.
- **Durable workflows:** Pair `createStore("./future.db")` with named actors so saved state resumes across restarts.

## API at a glance

```typescript
// Standalone actor (or persistent sidecar / warm pool)
const actor = createActor(source, { name, pool, memory, limits });

// Supervisor (coordinator)
const supervisor = createSupervisor(config);
const managed = supervisor.spawn(source, { name, pool, cluster, capabilities });
const group = supervisor.createGroup({ strategy, retry, cluster });
await supervisor.send(managed, msg, data, { timeout, retry, delay, defer });
await supervisor.fanOut([a, b], msg, data, { dataFor, concurrency });
supervisor.on("msg" | "start" | "exit" | "error", handler);
supervisor.use(msg, fn);                    // scoped Tier 2 read + automatic release
await supervisor.data.put(value, { ttlMs });
supervisor.stop(actorOrAddress);
await supervisor.shutdown();

// ActorRef (actor handle)
actor.address;
actor.receive(msg, data?);                  // IN -> sync FutureResult<void>
await actor.receive(msg, data, policy);     // IN -> Promise<FutureResult<void>> with SendPolicy
actor.on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", handler);
actor.stats();                              // { size, busy, idle, queued, maxQueue?, completed, replaced }
actor.use(msg, fn);                         // scoped Tier 2 read + automatic release
actor.link(other);
actor.monitor(other);
actor.getDiagnostics();
await actor.stop();

// Inside an actor (self, msg, ctx)
self.send(msg, data?);                      // OUT -> broadcast to on("msg") listeners
await self.send(target, msg, data?, policy?); // OUT -> directed to another actor
self.receive(msg, data?);                   // WITHIN -> enqueue on own mailbox
await ctx.send(target, msg, data?, policy?);
await ctx.fanOut([a, b], msg, data?, { dataFor, concurrency });
await ctx.write(msg, data, { type, share });
ctx.use(msg, fn);
ctx.resources.mailer.deliver(args);
ctx.capabilities.share(capability, actor);
ctx.task(name, executor, options);
ctx.stopTask(name);
ctx.state.get(key);
ctx.data.get(ref);
await ctx.spawn(source);
ctx.match(value, handlers);
ctx.stop();

// Isolates (WASM and VM)
const wasm = createIsolate(source, { type: "wasm", runtime, permissions, files, pool, timeoutMs });
const vm = createIsolate(source, { type: "vm", pool }); // or createVm(source, { pool })
wasm.receive(msg, data?);                   // IN -> sync FutureResult<void>
await wasm.receive(msg, data, policy);      // IN -> Promise<FutureResult<void>> with SendPolicy
wasm.on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", handler);
wasm.stats();
await wasm.stop();
```

## Supply-chain transparency

For supply-chain security auditing, every runtime dependency installed alongside `@nilejs/future` is listed below with its exact role:

| Package | Role in `@nilejs/future` |
|---|---|
| `@wasmer/sdk` | Executes sandboxed WebAssembly runtimes inside `createIsolate` / `createWasm` |
| `slang-ts` | Provides `Result`, `Option`, `safeTry`, `matchAll`, `superPromise`, and `superRunner` |
| `zod` | Validates resource boundary inputs, outputs, and remote cluster frames |
| `socket.io` & `socket.io-client` | Persistent WebSocket engine powering the `socket` cluster transport |
| `node-cron` | Parses cron expressions and timezone schedules inside `createScheduler` |

## Documentation

Browse the full index in [docs/README.md](./docs/README.md).

## Agent skill

This package ships an AI coding agent skill at `skill/SKILL.md` (`node_modules/@nilejs/future/skill/SKILL.md`).

## Contributors

Thanks to everyone contributing to `@nilejs/future`, including [@GaspardKirira](https://github.com/GaspardKirira) for setting up GitHub Actions CI.

## License

MIT License.
