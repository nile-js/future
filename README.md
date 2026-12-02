# Future

Erlang-inspired actors, isolates, and supervision for TypeScript on Bun.

## Why Future?

A function hangs in standard JavaScript. It does not crash or throw, it simply sits there holding memory and freezing your event loop. `AbortController` stops your code from waiting, while the work keeps running in the background.

Future gives each actor its own worker thread, mailbox, heap, and lifecycle. When an actor hangs, you call `stop()`. The thread ends immediately, memory is reclaimed, and the rest of your system keeps running.

For untrusted code or other languages, `createWasm` runs JavaScript, Python, or compiled `.wasm` binaries inside a locked-down WebAssembly sandbox, and `createVm` isolates code in its own OS process. All three share the same message-driven handle: `receive`, `subscribe`, and `stop`.

## Install

```bash
bun add @nilejs/future
```

For WebAssembly isolates (`createWasm`), install the optional peer package:

```bash
bun add @wasmer/sdk
```

Requires Bun 1.4.5 or newer. TypeScript 7 is the development toolchain; TypeScript 5.9.3 or newer is supported as a peer.

## Choose by what you want to solve

| If you want to... | Use |
|---|---|
| Run work you can stop at any time | `createSupervisor().spawn(handler)` |
| Send a message into an actor and get an immediate delivery result | `actor.receive("tag", data)` |
| Listen for messages an actor sends out | `actor.subscribe(fn)` |
| Deliver to a specific actor by handle or address | `ctx.send("tag", data, { to })` or `supervisor.send("tag", data, { to })` |
| Dispatch work across many actors with bounded concurrency | `supervisor.fanOut("tag", data, { to, dataFor, concurrency })` |
| Share large buffers or payloads locally with zero copy | `ctx.write("tag", data, { share })` and `actor.use(msg, fn)` |
| Match `Message`, `Result`, or `Option` with one function | `match(value, handlers)` |
| Isolate untrusted JS, Python, or `.wasm` with deny-by-default permissions | `createWasm(source, options)` |
| Run untrusted JS in a separate OS process | `createVm(source)` |
| Load an actor, VM, or WASM handler from a file | `{ file: "./handler.ts" }` |
| Connect actors across machines over Socket.IO or HTTP | `createCluster(config)` |
| Pass large JSON values across a cluster by reference | `supervisor.data.put(value)` and `ctx.data.get(ref)` |
| Restart crashed actors automatically with backoff | `supervisor.createGroup({ strategy, retry })` |
| Restrict which host services an actor may call | `resources` + `createCapability(...)` |
| Run named async work inside an actor | `ctx.task(name, executor, options)` |
| Run periodic, delayed, or cron work | `createScheduler()` |
| Keep actor state across restarts | `createStore({ path })` + `ctx.state` |

## One actor

```typescript
import { createSupervisor, match, println } from "@nilejs/future";

const supervisor = createSupervisor();

const greeter = supervisor.spawn((self, msg) => {
  match(msg, {
    greet: (m) => {
      const { name } = m.data as { name: string };
      self.send("greeted", { text: `hi ${name}` });
    },
    _: (m) => self.send("error", { reason: m.msg }),
  });
}, { name: "greeter" });

greeter.subscribe((msg) => {
  match(msg, {
    greeted: (m) => println((m.data as { text: string }).text),
    _: (m) => println("unknown message:", m.msg),
  });
});

const ack = greeter.receive("greet", { name: "Ada" });
if (ack.isErr) {
  println(ack.category, ack.error);
}
```

Every call follows one shape: `fn(msg, data?, options?)`.

- `actor.receive(msg, data?)` delivers a message into the actor and returns an immediate `FutureResult<void>` confirming whether it entered a live queue.
- `self.send(msg, data?)` broadcasts out to subscribers.
- `ctx.send(msg, data, { to })` delivers directly to another actor (including replying to `msg.from`).
- `actor.subscribe(fn)` listens to messages sent out by the actor.
- `actor.stop()` stops the actor immediately and reclaims its resources.

## Isolation levels

| Level | Runs in | Source | Stop behavior |
|---|---|---|---|
| Worker (`supervisor.spawn`) | Dedicated worker thread | Callback or `{ file }` | Thread stops, shared boxes and tasks are reclaimed |
| WASM (`createWasm`) | Sandboxed WebAssembly isolate | JS callback/file, Python string/file, or `.wasm` binary | Guest exits, sandbox and virtual files are freed |
| VM (`createVm`) | Dedicated OS process | Callback or `{ file }` | Subprocess stops, OS reclaims memory |

All three share the same handle methods (`receive`, `subscribe`, `stop`) and accept `{ file: "./path" }` as an alternative to inline code.

```typescript
import { createVm, createWasm, println } from "@nilejs/future";

const vm = createVm(async (self, msg, ctx) => {
  ctx.match(msg, {
    transform: (m) => self.send("result", { value: String(m.data).toUpperCase() }),
    _: (m) => self.send("error", { reason: m.msg }),
  });
});

const py = createWasm({ file: "./workers/stats.py" }); // infers runtime: "python"

vm.subscribe((m) => println("vm:", m.msg, m.data));
py.subscribe((m) => println("py:", m.msg, m.data));

vm.receive("transform", "hello");
py.receive("stats", { values: [10, 20, 30] });

await vm.stop();
await py.stop();
```

## Messaging and shared memory

Future provides two message paths: lightweight JSON messages for control and cluster traffic, and zero-copy shared memory for large local payloads.

### Directed messaging and reactive replies

Every message carries `msg.from`, the sender's address. To reply, send a message back to `msg.from`:

```typescript
const worker = supervisor.spawn(async (_self, msg, ctx) => {
  await ctx.match(msg, {
    double: async (m) => {
      const { value } = m.data as { value: number };
      await ctx.send("doubled", { value: value * 2 }, { to: m.from });
    },
    _: () => {},
  });
}, { name: "worker" });

const sent = await supervisor.send("double", { value: 21 }, { to: worker });
if (sent.isErr) {
  println(sent.category, sent.error);
}
```

### Shared memory (Tier 2)

`ctx.write(msg, data, options?)` auto-detects JSON, string, or binary payloads and writes them once into immutable shared memory. Read safely with `actor.use(msg, fn)` or `ctx.use(msg, fn)`, which always releases the memory box afterward:

```typescript
const analyzer = supervisor.spawn(async (self, msg, ctx) => {
  const written = await ctx.write("report", { rows: 10_000 }, { share: "owner" });
  if (written.isErr) {
    self.send("error", { reason: written.error });
  }
});

analyzer.subscribe((msg) => {
  match(msg, {
    report: (m) => {
      const result = analyzer.use(m, (reader) => reader.json() as { rows: number });
      if (result.isOk) {
        println("Rows:", result.value.rows);
      }
    },
    _: () => {},
  });
});

analyzer.receive("run");
```

## Unified `match` and errors

`match` works on `Message` objects, `slang-ts` `Result` (`Ok` / `Err`), and `Option` (`Some` / `None`) without import conflicts:

```typescript
import { match, println } from "@nilejs/future";

const outcome = await supervisor.send("ping", { n: 1 }, { to: worker });

match(outcome, {
  Ok: () => println("Delivered"),
  Err: (failed) => println(failed.category, failed.error),
});
```

Every `FutureResult` failure carries:

- `result.error` - a plain-language explanation you can log or surface directly
- `result.category` - a stable `UPPER_SNAKE_CASE` string for branching (for example `UNKNOWN_ADDRESS`, `ACTOR_STOPPED`, `CLUSTER_MISMATCH`, `AUTH_FAILED`, `RATE_LIMITED`, `POOL_EXHAUSTED`, `ISOLATE_CLOSED`)
- `result.raw` - the underlying cause object

## Clusters and remote actors

Declare a cluster once with `createCluster`. After binding a supervisor, group, or actor to it, `send` and `fanOut` use the same call shape locally and across nodes:

```typescript
import { createCluster, createSupervisor } from "@nilejs/future";

const compute = createCluster({
  name: "compute",
  transport: {
    type: "socket.io",
    listen: { port: 4700 },
    peers: { "node-b": "ws://10.0.0.2:4701" },
  },
  auth: { secret: clusterSecret },
});

const supervisor = createSupervisor({ node: "node-a", cluster: compute });
const echo = supervisor.spawn(handler, { name: "echo" });

await supervisor.send("ping", { n: 1 }, { to: echo });
```

Use a secret of at least 16 bytes and terminate TLS in front of the transport. Shared memory stays local to one runtime; remote payloads are JSON.

## Supervision

```typescript
const group = supervisor.createGroup({
  strategy: "one-for-one",
  retry: { max: 5, backoff: "exponential" },
});

const worker = group.spawn(handler, { name: "worker" });
worker.link(dependency);
watcher.monitor(worker);
```

- `one-for-one` restarts only the actor which failed.
- `one-for-all` restarts every actor in the group.
- `rest-for-one` restarts the failed actor and every actor spawned after it.
- A link ties two actors together: when either stops, the other stops.
- A monitor receives a `DOWN` message when the watched actor stops.

A named actor keeps its address across a supervised restart.

## Resources and capabilities

Resources expose validated main-thread services to actors. Capabilities restrict which resource methods an actor may call:

```typescript
import { createCapability, createSupervisor } from "@nilejs/future";
import { z } from "zod";

const supervisor = createSupervisor({
  resources: {
    db: {
      query: {
        input: z.object({ sql: z.string() }),
        output: z.any(),
        handler: async ({ sql }) => runQuery(sql),
      },
    },
  },
  capabilities: { enforce: true },
});

const readDb = createCapability({ resource: "db", methods: ["query"], maxUses: 100 });

const reader = supervisor.spawn(async (self, _msg, ctx) => {
  const rows = await ctx.resources.db.query({ sql: "select 1" });
  self.send("rows", { rows });
}, { name: "reader", capabilities: [readDb] });
```

Inside an actor, pass authority on explicitly:

```typescript
await ctx.capabilities.share(readDb.id, other);     // both keep it
await ctx.capabilities.transfer(readDb.id, other);  // sender loses it
const narrower = await ctx.capabilities.extend(readDb.id, { maxUses: 10 });
```

## API at a glance

```typescript
// Supervisor
const supervisor = createSupervisor(config);
const actor = supervisor.spawn(callbackOrFile, { name, cluster, capabilities });
const group = supervisor.createGroup({ strategy, retry, cluster });
await supervisor.send(msg, data, { to });
await supervisor.fanOut(msg, data, { to, dataFor, concurrency });
await supervisor.data.put(value, { ttlMs });
supervisor.stop(actorOrAddress);
await supervisor.shutdown();

// ActorRef
actor.address;
actor.receive(msg, data?);       // immediate FutureResult<void>
actor.subscribe(fn);             // returns unsubscribe()
actor.use(msg, fn);              // scoped Tier 2 read + release
actor.read(msg);
actor.release(handle);
actor.link(other);
actor.monitor(other);
actor.getDiagnostics();
actor.stop();

// Inside an actor (self, msg, ctx)
self.send(msg, data?);           // broadcast to subscribers
await ctx.send(msg, data, { to });
await ctx.fanOut(msg, data, { to, dataFor, concurrency });
await ctx.write(msg, data, { type, share });
ctx.use(msg, fn);
ctx.read(msg);
ctx.release(handle);
ctx.resources.db.query(args);
ctx.capabilities.share(capability, actor);
ctx.task(name, executor, options);
ctx.stopTask(name);
ctx.state.get(key);
ctx.data.get(ref);
await ctx.spawn(callbackOrFile);
ctx.match(value, handlers);
ctx.stop();

// Isolates (VM & WASM)
const vm = createVm(callbackOrFile);
const wasm = createWasm(source, { runtime, permissions, files, timeoutMs });
wasm.receive(msg, data?);        // immediate FutureResult<void>
wasm.subscribe(fn);              // returns unsubscribe()
await wasm.stop();
```

## Constraints

- Actor bodies cannot capture outer variables; state arrives through messages, `self`, or `ctx`.
- Tier 2 shared memory stays inside one runtime; remote payloads are JSON.
- Message data must be cloneable.
- Bun 1.4 does not enforce a worker heap limit; use `createWasm` for sandboxed isolation or `createVm` for an OS memory boundary.
- WASM isolates relay messages as JSON and anchor sandbox files inside `/workspace`.
- Supervision events stay inside one supervisor.

## Documentation

Browse the full index in [docs/README.md](./docs/README.md), or jump directly to a guide:

- [Messaging](./docs/messaging.md): Universal `fn(msg, data?, options?)`, immediate results, reactive replies, error categories
- [Architecture](./docs/architecture.md): Execution model, actor caps, memory pool, `slang-ts` integration
- [Shared Memory](./docs/shared-memory.md): Zero-copy Tier 2 writes, `use()` scoped reads, sharing, leases
- [Addressing](./docs/addressing.md): Stable actor addresses, directed sends, supervision by address
- [Fan-out](./docs/fan-out.md): Dispatching across many actors with bounded concurrency
- [Supervision](./docs/supervision.md): Restart strategies, groups, linking, monitoring, stopping
- [WASM Isolates](./docs/wasm.md): Sandboxed JS, Python, and `.wasm` binaries with deny-by-default permissions
- [Clusters and Transport](./docs/transport.md): Connecting runtimes over Socket.IO or HTTP
- [Resources](./docs/resources.md): Validated main-thread service calls and cleanup hooks
- [Capabilities](./docs/capabilities.md): Narrowing, sharing, transferring, and extending resource authority
- [Tasks](./docs/tasks.md): Named async computations inside an actor
- [Data References](./docs/data.md): Passing cached JSON values across a cluster by reference
- [Scheduling](./docs/scheduling.md): Intervals, one-shot timers, and cron schedules
- [Persistence](./docs/persistence.md): Durable actor state across restarts
- [Diagnostics](./docs/diagnostics.md): Configuration, sampling, and runtime metrics

## Agent skill

This package ships an agent guide at `skill/SKILL.md` (`node_modules/@nilejs/future/skill/SKILL.md`) covering APIs, error categories, and conventions for AI coding assistants.

## Benchmarks

```bash
bun run bench
```

## Contributing

Contributions are welcome. This is an open source project.

## License

MIT License.
