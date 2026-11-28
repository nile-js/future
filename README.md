# Future

High-performance actor and task primitives for Typescript, inspired by Erlang

## Why Future?

Imagine you have a function that processes a file. It works. Then one day it hangs, not crashes, not throws, just sits there consuming memory and holding connections. The event loop is frozen. Your server stops responding. And `AbortController` will not save you; it just stops you from waiting while the code keeps running in the background, you basically just ignore to wait for the results, the execution continues.

In a standard JavaScript runtime, you have no way to stop it. No way to reclaim the memory. No way to know what went wrong. You restart the process and hope it does not happen again.

Future changes this. Every piece of work runs in its own threads called actors with its own memory. If it hangs, you kill it on demand like a trigger, the thread dies, memory is freed, and the rest of your system keeps running. You can do this from anywhere: a timeout, a user action, a monitoring signal. The actor stops, resources clean up, and nothing else is affected.

Future makes sure the actors are light and pretty optimized so the system doesn't become so memory hungry and we lose the benefits of doing all this to begin with. This is achieved via 2 tier communication mechanisms between actors where 1 is lighter and default and 2 is zero copy shared immuatable memory strategy which maximum optimization and control and predictable scaling.

The core promise is: **future brings battle tested erlang fault tolerence, self healing and concurrency to javascript so you can run anything, kill it anytime, clean up automatically and restart on failure without dealing with underlying complexity**.

## What You Can Build

Future is not just actors. It is a complete concurrency system:

- **Parallel workloads**: You can run hundreds of tasks simultaneously, each in its own thread. One slow task never blocks another.
- **Shared memory at zero cost**: Pass large data between threads without copying. Write once, read from anywhere, no serialization overhead.
- **Self-healing systems**: Actors fail, the supervisor restarts them. Link dependent actors so they recover together. Monitor what matters and react to failures.
- **Safe resource access**: Workers call databases, APIs, and filesystems through a proxy that validates every input and output. Nothing touches the main thread directly.
- **Dynamic actor trees**: Spawn child actors from inside workers. Build pipelines, fan-out/fan-in patterns, and supervision hierarchies that grow with your workload.

## Featured Example

An actor processes data. If it hangs, you terminate it. Resources clean up. Other actors are untouched.

```typescript
import { createSupervisor, match, println } from "@nilejs/future";

const supervisor = createSupervisor({
  maxActors: 10,
  memory: { poolSize: 5, boxSize: "1mb" },
  timeouts: { defaultLeaseMs: 5000 },
});

// Spawn an actor that does real work
const actor = supervisor.spawn(async (self, msg, ctx) => {
  self.emit("started", { input: msg.input });

  // Heavy computation or external call that might hang
  // (all logic must be inside the callback — outer scope is not available)
  const result = await (async () => ({ text: msg.input.toUpperCase() }))();
  const encoded = ctx.fmt.encode({ text: result.text });

  // Write result to shared memory, zero-copy, single call
  const writeResult = await ctx.write({
    msg: "done",
    type: "json",
    data: encoded,
    share: "owner",
  });

  if (writeResult.isOk) {
    println("written to box", writeResult.value.boxIndex);
  }
});

// Send work to the actor
actor.receive({ input: "process me" });

// Read results from the main thread. `done` is auto-delivered here because
// the write used share: "owner" — no self.emit needed for the handle.
actor.subscribe((msg) => {
  match(msg, {
    started: (m) => println("Started:", (m.data as { input: string }).input),
    done: (m) => {
      if (!m.handle) return;
      const reader = actor.read(m);
      if (reader) {
        println("Result:", reader.json());
        actor.release(m.handle);
      }
    },
    // Every actor explicitly handles unknown mail — never drop it silently
    _: (m) => println("unknown message:", m.msg),
  });
});

// Hung after 3 seconds? Kill it. Everything else keeps running.
setTimeout(() => actor.terminate(), 3000);
```

## How It Works

Future uses two tiers of communication:

**Tier 1, Signals.** Lightweight messages via `postMessage`. Progress updates, heartbeats, task dispatch. Small, fast, JSON-encoded.

**Tier 2, Shared memory.** Large data lives in `SharedArrayBuffer` segments. Workers write directly to their assigned box. The supervisor routes a handle to authorized readers. No serialization, no copying, no contention.

When an actor finishes writing, it commits. The supervisor marks the box as ready and delivers a handle to every reader that is authorized to see it. Readers decode in place. When everyone is done, the box returns to the pool.

Every box has a lease. If an actor holds a box too long (crashed, hung, forgot to release), the supervisor forces it free. You can reset the lease with `ctx.heartbeat()` during long operations, or let the system handle it automatically on any interaction.

## Inspired by Erlang

Future draws from three decades of battle-tested concurrency:

**Let it crash.** Do not wrap every call in try-catch. Let actors fail and let the supervisor decide what to do. Your code stays focused on the happy path.

**Supervision trees.** Actors form hierarchies. When one fails, the supervisor restarts it, restarts its siblings, or tears down the whole group, depending on the strategy you chose.

**Isolation by default.** Actors share nothing. No shared mutable state, no race conditions, no locks. Communication happens through messages and immutable shared memory.

**Linking and monitoring.** Link two actors and they die together, useful for tightly coupled dependencies. Monitor an actor and get a `DOWN` notification when it fails, useful for cleanup and logging.

## Install

```
npm install @nilejs/future
```

**Requirements:** Bun v1.4+ (tested on 1.4.4), TypeScript v4.5+

Future is designed for the Bun runtime. Node.js support is planned but not yet available.

## Isolation Model

Actors are **logically isolated**: callbacks are serialized, all state lives in
`msg`/`ctx`, and each actor runs in its own worker thread. Each worker receives
Node-compatible `resourceLimits` (default old gen 128MB / young gen 8MB).

> **Known limitation:** Bun 1.4.4 does **not enforce** `resourceLimits` — JSC
> has no per-VM heap ceiling, so the values are accepted but allocation is not
> capped (Node behavior lands in upstream PR #32896). For hard memory
> isolation today, use `createVm`, which gives a real OS process boundary.

For code you cannot trust at all, there is `createVm` — a deliberately minimal
**OS subprocess** container. It is HEAVY: ~50-100ms spawn, its own process
memory, serialized (non-zero-copy) IPC. Use it ONLY for untrusted/plugin code,
multi-tenant bounding, or risky native addons. Everything else should use
`createSupervisor`.

```typescript
import { createVm, match, println } from "@nilejs/future";

const vm = createVm(async (self, msg, ctx) => {
  ctx.match(msg as { msg: string; data?: unknown }, {
    transform: (m) => {
      // Inline the logic — outer scope is not available inside the VM
      self.emit("result", { data: { safe: String(m.data) } });
    },
    // VMs own their unknown mail too — reply, don't drop
    _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
  });
});

vm.send({ msg: "transform", data: "..." });
vm.receive((m) => {
  match(m, {
    result: (r) => println("Result:", r.data),
    _: (r) => println("unknown message:", r.msg),
  });
});
await vm.close(); // kills the subprocess; OS reclaims everything
```

No actors, no spawn, no supervision inside the VM — one callback, one
subprocess, send + receive. Limited by design so it is not overused.

## Core Concepts

### Supervisor

The orchestrator. It creates actors, monitors health, manages the memory pool, routes messages, and handles failures.

```typescript
const supervisor = createSupervisor({
  maxActors: 10,
  memory: { poolSize: 5, boxSize: "1mb" },
  timeouts: { defaultLeaseMs: 5000 },
  strategy: "one-for-one",
  retry: { max: 3, backoff: "exponential" },
});
```

### Actor

An isolated execution context in its own thread. Actors communicate through messages and shared memory, never through shared state.

```typescript
const actor = supervisor.spawn(async (self, msg, ctx) => {
  // self, send messages, terminate
  // msg,  incoming message
  // ctx,  shared memory, resources, formatting
});
```

### Modes

`spawn` takes a `mode` — **local is the default**:

| Mode | Where it runs | Scope | Boundary |
|---|---|---|---|
| `local` (default) | In-process, async FIFO pump | Full lexical scope (closures work) | None — a throw terminates the actor, not a thread |
| `worker` | Own worker thread | Serialized callback, no outer scope | Hard thread boundary, independently killable |
| `remote` | Another Future runtime | — | Throws `not implemented` until Phase 4 |

```typescript
import { createSupervisor, match } from "@nilejs/future";

const supervisor = createSupervisor({
  maxActors: 10,
  memory: { poolSize: 5, boxSize: "1mb" },
  timeouts: { defaultLeaseMs: 5000 },
});

// Local actors (the default) keep lexical scope — objects, `let`, and
// functions all resolve; nothing is serialized.
const config = { prefix: "hello", suffix: "!" };
const greeter = supervisor.spawn((self, msg) => {
  match(msg as { msg: string; data?: string }, {
    greet: (m) => self.emit("greeted", { text: `${config.prefix} ${m.data}${config.suffix}` }),
    _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
  });
});

greeter.receive({ msg: "greet", data: "world" }); // greeted: "hello world!"

// Opt into isolation for code you don't trust
const isolated = supervisor.spawn(untrusted, { mode: "worker" });
```

Worker/remote callbacks are serialized (`fn.toString()` → reconstructed): `let`, objects, functions, and imports are unavailable — with one quirk, Bun inlines `const` primitives into the serialized source, so never rely on captured values. Children inherit the spawner's mode. `match`/`ctx.match` work identically in every mode.

### Addressing

Actors are addressed by plain, serializable data — never by a process handle:

```typescript
// Internal — you never build one yourself.
type ActorAddress = { cluster?: string; node: string; actor: string };
```

`actor` is the stable `config.name` (unique per supervisor, preserved across supervised restarts); unnamed actors fall back to their instance id. `cluster` is only present for remote-capable actors. Addresses stay opaque: pass the actor handle you have.

```typescript
const supervisor = createSupervisor({ node: "node-a" }); // every option has a default
const greeter = supervisor.spawn(handler, { name: "greeter" });

const result = await supervisor.send(greeter, "greet", { text: "hi" });
if (result.isErr) {
  // Branch on the code; the readable detail rides slang's `raw`.
  if (result.error === "unknown_address") println(result.raw?.message);
}

// From inside any actor (local or worker) — pass the handle you have:
const sent = await ctx.send(greeter, "greet", { text: "hi" });
```

`send(to: ActorRef | ActorAddress, …)` returns `Promise<ActorSendResult>` (`Result<void, ActorErrorCode>`). Codes: `unknown_address`, `actor_terminated`, `unknown_node`, `transport_failed`, `auth_failed`, `cluster_mismatch`, `rate_limited`, `send_timeout`, `request_timeout`, `delivery_failed`. `Ok` means routed into a live actor's queue (not proof of handling). Messages carry the sender's address in `from`. `self.emit` broadcasts to subscribers — directed delivery is `ctx.send` / `supervisor.send`.

`link`, `monitor`, and `terminateActor` accept a ref **or** an address, so discovering an actor by address is enough:

```typescript
watcher.monitor(target.address);
supervisor.terminateActor(target.address);
```

### Clusters & Remote

Remote messaging is declared, not hand-wired. A **cluster group** binds transport, auth, and policies; pass it to a supervisor, a supervision group, or one actor. Everything else looks exactly like local code.

```typescript
import { createClusterGroup, createSupervisor } from "@nilejs/future";

const compute = createClusterGroup({
  name: "compute",
  transport: {
    type: "socket.io",                          // or { type: "http" }
    listen: { port: 4700 },                     // optional inbound peers; host defaults to 127.0.0.1
    peers: { "node-b": "ws://10.0.0.2:4701" },  // node id -> endpoint (Socket.IO)
  },
  auth: { secret: clusterSecret },              // HMAC on the handshake and every envelope
  policies: {
    maxMessageBytes: 1_048_576,
    rateLimit: { perSecond: 200, burst: 400 },
    allowActors: ["echo", "worker"],            // optional addressability allowlist
  },
});

const supervisor = createSupervisor({ node: "node-a", cluster: compute });
const echo = supervisor.spawn(handler, { name: "echo" }); // inherits compute

// Same call as local — addresses are extracted internally.
await supervisor.send(echo, "ping", { n: 1 });

// Inside a callback, reply to the handle that arrived in `msg.from`:
// await ctx.send(msg.from, "pong", { n: 1 });
```

HTTP uses the same envelope and the same API:

```typescript
const ingest = createClusterGroup({
  name: "ingest",
  transport: {
    type: "http",
    listen: { port: 8080 },
    peers: { "node-b": "http://10.0.0.2:8081" },
  },
  auth: { secret: clusterSecret },
});
```

Binding resolution is actor → supervision group → supervisor. Actors with no cluster stay local-only; sending across clusters returns `Err("cluster_mismatch")`. One zod-validated, HMAC-signed JSON envelope (`v`, `id`, `ts`, `from`, `to`, `msg`, `data`) crosses either transport; receivers check signature, timestamp, replay id, cluster name, and the allowlist.

**Tier 2 is local-only.** SAB handles never cross a transport; remote `data` is JSON. Cross-node link/monitor/`DOWN` is not implemented yet.

### Request / Response

`request` is request/response over ordinary messages — same code local and remote:

```typescript
const reply = await supervisor.request(echo, "greet", { name: "Ada" }, { timeoutMs: 2000 });
if (reply.isOk) println(reply.value.data);

// Inside the target actor:
match(msg, {
  greet: (m) => ctx.reply(m, { text: `hi ${m.data.name}` }),
  _: (m) => self.emit("error", { reason: m.msg }),
});
```

`request(to, msg, data?, { timeoutMs? })` returns `Promise<Result<Message, ActorErrorCode>>` with the reply (`msg: "reply"`, `from` = target). `ctx.reply(m, data)` works because request messages carry an internal `id`; you never handle it. Timeout → `Err("request_timeout")`. Replies are transport-native: a Socket.IO ack or the HTTP response body, all signed by the same envelope. At-most-once — no automatic retries or offline queue.

### Fan-out & Reduction

One request per target, collected at the originator — local, worker, or remote:

```typescript
const report = await supervisor.fanOut(workers, "work", {
  dataFor: (_target, index) => ({ shard: index }),  // or a shared `data` value
  timeoutMs: 5000,
  concurrency: 4,
  reduce: (replies) => replies.reduce((sum, r) => sum + (r.data as { n: number }).n, 0),
});

report.fulfilled;   // successes
report.failed;      // failures
report.results;     // per-target { index, ok, reply?, error? } in input order
report.reduced;     // reducer output — on the originator, successes in input order
```

- Never rejects for target failures; each entry carries the typed `ActorError`.
- `data` is shared by all targets; `dataFor(target, index)` builds per-target payloads. Both run at the originator and are never serialized to peers.
- `reduce` only runs when at least one target succeeded; a throwing reducer is captured in `report.reduceError`.
- Same call on `ctx.fanOut` inside any actor (a worker runs the algorithm in the worker). `concurrency` defaults to the target count.

### Capabilities

Capabilities are explicit resource authority above the resource manager. Enforcement is opt-in; `share`, `transfer`, and `extend` are the only operations:

```typescript
import { createCapability, createSupervisor } from "@nilejs/future";

const readDb = createCapability({ resource: "db", methods: ["query"], maxUses: 100 });

const supervisor = createSupervisor({
  resources,
  capabilities: { enforce: true },   // default false = legacy behavior
});

const reader = supervisor.spawn(handler, { name: "reader", capabilities: [readDb] });

// Inside any actor:
await ctx.capabilities.extend(readDb.id, { methods: ["query"], maxUses: 10 }); // narrower only
await ctx.capabilities.share(readDb.id, otherActor);                            // both keep it
await ctx.capabilities.transfer(readDb.id, otherActor);                         // sender loses it
```

Derivation is monotonic: a derived capability can only narrow resource/methods/expiry/uses and can only disable transfer/share. Capabilities are local to a supervisor (the resource owner); cluster envelopes still use node-level HMAC.

### Data refs

Large-ish values can be cached per node and passed as serializable refs instead of repeated payloads:

```typescript
const ref = await supervisor.data.put({ report: "..." }, { ttlMs: 60_000 });
await supervisor.send(remoteActor, "use-report", { ref });

// Receiver, local or remote:
const value = await ctx.data.get(ref);
```

The cache is bounded (`maxEntries`, `ttlMs`, `maxBytes` under cluster `policies.dataCache`), JSON-only, and served by a hidden local actor over normal request/reply. A ref requires a supervisor cluster; refs are bearer tokens (unguessable keys), not an authorization boundary.

### Scheduling

Optional, above actors — scheduling triggers normal Future work:

```typescript
import { createScheduler } from "@nilejs/future";

const scheduler = createScheduler();
scheduler.every(60_000, () => supervisor.send(worker, "tick"));
scheduler.at(Date.now() + 5_000, () => supervisor.send(worker, "once"));
scheduler.cron("0 9 * * MON", () => supervisor.send(worker, "weekly"), {
  timezone: "America/New_York",
});
scheduler.stop();
```

Cron uses `node-cron` (optional seconds field, `timezone` option, no-overlap prevention). Handlers that throw do not stop the schedule.

### Persistence

Durable actor state is opt-in and backed by `bun:sqlite`:

```typescript
import { createStore, createSupervisor } from "@nilejs/future";

const store = createStore({ path: "./future.db" });
const supervisor = createSupervisor({ node: "a", store });

supervisor.spawn(async (self, msg, ctx) => {
  const count = (await ctx.state.get("count")) as number | undefined ?? 0;
  await ctx.state.set("count", count + 1);
  self.emit("count", { count: count + 1 });
}, { name: "counter" });
```

State is namespaced by actor address, so a named actor sees its state again after a supervised restart or a new supervisor with the same store/node/name. Unnamed actors do not recover (their address changes). Values are JSON; the store is user-owned and never closed by the supervisor.

### Context

Injected into every actor callback. Everything the actor needs:

| Method | Tier | What it does |
|---|---|---|
| `self.emit(msg, data?)` | 1 | Broadcast a signal to subscribers |
| `ctx.write({ msg, type, data, share? })` | 2 | Write to shared memory, returns `Result<Lock, string>` |
| `ctx.read(msg)` | 2 | Read shared memory, returns `ChainableReader` or `null` |
| `ctx.release(handle)` | 2 | Free a shared memory box |
| `ctx.heartbeat()` | 1 | Reset the lease timer during long work |
| `ctx.resources.*` | 1 | Call main-thread services through a proxy |
| `ctx.link(actor \| address)` | 1 | Bi-directional failure propagation |
| `ctx.monitor(actor \| address)` | 1 | Get a `DOWN` notification when an actor dies |
| `ctx.send(actor \| address, msg, data?)` | 1 | Directed message; returns `Promise<ActorSendResult>` |
| `ctx.request(actor \| address, msg, data?, opts?)` | 1 | Request/response; returns `Promise<Result<Message, ActorErrorCode>>` |
| `ctx.reply(m, data?)` | 1 | Reply to a request message (`m.id` is internal) |
| `ctx.fanOut(targets, msg, opts?)` | 1 | One request per target; returns `FanOutReport` (originator reduce) |
| `ctx.capabilities.*` | n/a | `share` / `transfer` / `extend` held capabilities |
| `ctx.data.*` | n/a | Cluster cache `put` / `get` / `delete` (JSON refs) |
| `ctx.state.*` | n/a | Durable actor state `get` / `set` / `delete` / `keys` (needs a store) |
| `ctx.spawn(callback)` | 1 | Create a child actor from inside a worker |
| `ctx.task(name, executor, opts?)` | n/a | Start/replace a named owned SuperPromise; settle auto-sends `task-settled` |
| `ctx.abortTask(name)` | n/a | Abort a named owned task; returns whether one was running |
| `ctx.terminate()` | 1 | Stop the actor |
| `ctx.match(msg, handlers)` | n/a | Tag-dispatch on `msg.msg`; `_` fallback required and must handle unknown mail |
| `match(msg, handlers)` | n/a | Same helper as import / bare global in callbacks (no outer scope there) |
| `ctx.isCancelled` | 1 | Check if the actor has been terminated |
| `ctx.fmt.*` | n/a | Buffer allocation and serialization utilities |

### Communication

- **Tier 1 (Control):** `self.emit("event", data)` broadcasts; `ctx.send(address, "event", data)` targets one actor. Both auto-inject `from`.
- **Tier 2 (Data):** `ctx.write()` → `ctx.read()` → `ctx.release()`, zero-copy, ref-counted, immutable after commit

### Message Shape

```typescript
type ActorAddress = { readonly cluster?: string; readonly node: string; readonly actor: string };

type Message = {
  readonly msg: string;         // Dispatch key
  readonly type?: FmtType;      // "json" | "string" | "binary" | "cbor"
  readonly data?: unknown;      // Tier 1 payload
  readonly handle?: Lock;       // Tier 2 shared memory reference
  readonly from: ActorAddress;  // Auto-injected by supervisor
  readonly id?: string;         // Request correlation only — reply via ctx.reply(m)
};
```

## API Reference

### Supervisor

```typescript
const actor = supervisor.spawn(callback, { name?: string, timeoutMs?: number });
const group = supervisor.createGroup({ strategy, retry?: { max, backoff, delayMs? } });
supervisor.node;                                    // Node identity for ActorAddress
await supervisor.send(actor.address, "msg", data);  // Directed send → ActorSendResult
await supervisor.fanOut([actor], "work", { reduce }); // One request per target
await supervisor.data.put(value);                   // Cluster data ref
supervisor.terminateActor(actor.id);                // id or actor.address
const unsub = supervisor.subscribe((msg) => { ... });
await supervisor.shutdown();
const diag = supervisor.getDiagnostics();
```

### ActorRef

```typescript
actor.address;                                     // Routable { node, actor }
actor.receive(msg);                                // Send a message to the actor
const unsub = actor.subscribe((msg) => { ... });  // Subscribe to messages
actor.terminate();                                 // Kill the actor thread
const reader = actor.read(msg);                   // Read Tier 2 data
actor.release(handle);                            // Free shared memory box
const diag = actor.getDiagnostics();
actor.link(other);                                // Bi-directional link (ref or address)
actor.monitor(other);                             // Uni-directional monitor (ref or address)
```

### Message Dispatch

Dispatch on the message tag with `match` — it reads `msg.msg` and passes the
full message to the matched handler (`_` fallback required). It wraps
slang-ts's `matchAll` (which handles primitives only) for message objects.
Inside serialized actor/vm callbacks, `match` is a bare global and `ctx.match`
— no import needed there, since outer scope is unavailable:

```typescript
actor.subscribe((msg) => {
  match(msg, {
    progress: (m) => println("Progress:", (m.data as { percent: number }).percent),
    result: (m) => println("Result:", m.data),
    // Explicit unknown-mail handling is mandatory — match() throws without `_`,
    // and a silent `_` hides protocol bugs
    _: (m) => println("unknown message:", m.msg),
  });
});
```

### Tasks

Actors coordinate owned computations via slang-ts `SuperPromise` — no separate task abstraction. `ctx.task` registers under a name, starts the lazy executor, and returns it for direct await; settling auto-sends a plain `task-settled` envelope to self:

```typescript
const agent = supervisor.spawn(async (self, msg, ctx) => {
  match(msg, {
    research: (m) => {
      ctx.task("deep-dive",
        async (signal) => fetchPaper(m.data.url, { signal }),
        { timeout: 30_000, retry: 2 });
    },
    cancel: (m) => ctx.abortTask(m.data.name),
    "task-settled": (m) => {
      const s = m.data as { name: string; ok: boolean; value?: unknown; error?: string };
      if (s.ok) self.emit("summarize", { result: s.value });
      else println("task failed:", s.name, s.error);
    },
    _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
  });
});
```

Rules: duplicate names replace (previous task aborted); `ctx.abortTask(name)` returns whether a running task was aborted; task failure arrives as a message and never kills the actor; `terminate` aborts owned tasks (worker tasks die with the worker); slang options (`timeout`, `retry`, `delay`) pass straight through — aborts are cooperative, the executor must observe its signal.

## Constraints

**Data Transfer:**
- Arguments and return values must be cloneable (JSON-compatible or `Uint8Array`)
- Large data should use Tier 2 shared memory instead of serialization
- Resource methods must declare input and output validation schemas

**Execution Model:**
- Local mode (default): callbacks run in-process with closures; delivery is async (FIFO pump)
- Worker/remote mode: callbacks are serialized, outer scope is not available (Bun may inline `const` primitives — never rely on it)
- All state must be passed via message or accessed through context
- Heartbeat timeout defaults to 5000 milliseconds (configurable)

**Shared Memory:**
- `ctx.write()` returns `Promise<Result<Lock, string>>`, check `result.isOk`
- `ctx.read(msg)` returns `ChainableReader | null`, sync, zero-copy
- `ctx.release(handle)` decrements the reference count; box frees at zero
- Data is immutable after commit

## Use Cases

**AI Agent Systems:**
- Run agents that can hang or loop infinitely, kill them on demand
- Share large context windows between agents with zero-copy memory
- Manage multi-agent workflows where one failure should not cascade

**Data Processing Pipelines:**
- Parallel transformation stages that cannot block each other
- ETL workflows that survive individual stage failures
- Media processing with isolated actors and automatic cleanup

**Background Jobs:**
- Cancellable jobs with guaranteed resource cleanup
- Queue systems where one failure does not halt the pipeline
- Long-running tasks with configurable timeout and retry

**Sandboxed Execution:**
- Run untrusted or unpredictable code safely
- Plugins and extensions with limited trust
- Any scenario where hanging code must be killed, not ignored

## Benchmarks

Run the benchmark suite (each benchmark measured 3 times, then averaged):

```
bun run bench
```

Individual benchmarks live in `benchmarks/` and can be run directly, e.g.
`bun run benchmarks/tier1-throughput.ts`. The suite covers:

- Raw worker IPC round-trip (baseline, no actor system)
- Tier 1: actor sends 100 signals
- Tier 2: shared-memory write+read at 64B / 256B / 1KB / 4KB
- Actor spawn + first-signal latency
- Memory pool: 6 concurrent write+read+release

Close other heavy programs before running — results are machine-dependent and
noisy on this laptop (4GB RAM). Memory figures report heap growth while
measuring plus peak process memory.

## Deep Dives

- [Architecture](https://github.com/nile-js/future/blob/main/docs/architecture.md) — Worker model, memory pool, state machine, performance
- [Shared Memory](https://github.com/nile-js/future/blob/main/docs/shared-memory.md) — Tier 2, write/read/release, authorization, lease system
- [Supervision](https://github.com/nile-js/future/blob/main/docs/supervision.md) — Strategies, groups, linking, monitoring, termination guarantees
- [Diagnostics](https://github.com/nile-js/future/blob/main/docs/diagnostics.md) — Configuration reference, sampling, metrics
- [Resources](https://github.com/nile-js/future/blob/main/docs/resources.md) — Intent relay, schema validation, cleanup hooks

## Contributing

Contributions are welcome. This is an open source project.

## License

MIT License

## Status

This project is still work in progress and may not be production ready yet. APIs may change as the library evolves.
