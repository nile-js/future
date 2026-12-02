# @nilejs/future agent skill

Use this skill to write correct TypeScript with `@nilejs/future`: its APIs, messaging patterns, error categories, and conventions.

## What Future is

`@nilejs/future` brings Erlang-style actors, supervision, and isolates to TypeScript on Bun (1.4.5+):

- **Worker actors**: `createSupervisor().spawn(callbackOrFile, options?)` - one worker thread per actor, stoppable on demand
- **Sandboxed WebAssembly isolates**: `createWasm(source, options?)` - JS (default), Python, or compiled `.wasm` binaries with deny-by-default permissions (`@wasmer/sdk` optional peer)
- **OS process VMs**: `createVm(callbackOrFile)` - separate subprocess isolation for untrusted JS
- **Two-tier messaging**: lightweight JSON messages + zero-copy shared memory (`ctx.write` + `actor.use` / `ctx.use`)
- **Supervision**: `createGroup({ strategy, retry })`, `link`, `monitor`, `DOWN` notifications
- **Clusters**: `createCluster(config)` over Socket.IO or HTTP, plus cluster `data` references
- **Control & state**: `resources` + `createCapability`, `ctx.task`, `createScheduler`, `createStore` (`ctx.state`)
- **Functional utilities**: re-exports `slang-ts` (`Ok`, `Err`, `option`, `safeTry`, `matchAll`, `println`, `pipe`, etc.) plus unified `match`

Import only what you need:

```ts
import { createSupervisor, createVm, createWasm, createCluster, match, println } from "@nilejs/future";
```

## Core messaging contract

Every messaging call uses `fn(msg, data?, options?)`:

- `actor.receive(msg, data?)`: deliver INTO an actor -> returns `FutureResult<void>` immediately
- `actor.subscribe(fn)`: listen to messages the actor sends OUT -> returns unsubscribe function
- `actor.stop()`: stop immediately and reclaim resources
- `self.send(msg, data?)`: inside an actor, broadcast OUT to subscribers -> `FutureResult<void>`
- `ctx.send(msg, data, { to })`: inside an actor, directed delivery to another actor -> `Promise<FutureResult<void>>`
- `supervisor.send(msg, data, { to })`: main-thread directed delivery -> `Promise<FutureResult<void>>`
- `supervisor.fanOut(msg, data, { to, dataFor?, concurrency? })`: reactive multi-target dispatch -> `Promise<FanOutReport>`

`createVm` and `createWasm` expose the exact same handle verbs: `receive`, `subscribe`, `stop`.

There is one way to communicate: messages and reactive replies via `ctx.send("reply-tag", payload, { to: msg.from })` or `self.send(...)`.

### One actor example

```ts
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
    _: (m) => println("unknown:", m.msg),
  });
});

const ack = greeter.receive("greet", { name: "Ada" });
if (ack.isErr) {
  println(ack.category, ack.error);
}
```

### Reactive request-reply between actors

```ts
const responder = supervisor.spawn(async (_self, msg, ctx) => {
  await ctx.match(msg, {
    double: async (m) => {
      const { value } = m.data as { value: number };
      await ctx.send("doubled", { value: value * 2 }, { to: m.from });
    },
    _: () => {},
  });
}, { name: "responder" });

const caller = supervisor.spawn(async (self, msg, ctx) => {
  await ctx.match(msg, {
    start: async (m) => {
      const { to } = m.data as { to: typeof responder.address };
      await ctx.send("double", { value: 21 }, { to });
    },
    doubled: (m) => self.send("result", m.data),
    _: () => {},
  });
}, { name: "caller" });

caller.receive("start", { to: responder.address });
```

## Unified `match`

Root `match(value, handlers)` dispatches on all three types without colliding with `slang-ts`:

- `Result` (`Ok` / `Err`)
- `Option` (`Some` / `None`)
- `Message` (tag keys + required `_` fallback)

Inside serialized actor, VM, and JS WASM callbacks, `match` and `ctx.match` are available automatically.

## Error handling (`FutureResult` & `FutureErrorCategory`)

Operations return `FutureResult<T>`. On failure (`result.isErr`):

- `result.error` is a plain-language human message
- `result.category` is a stable `UPPER_SNAKE_CASE` string (branch on this, never on `.error` text)
- `result.raw` holds `{ category, message }`

Categories:
`UNKNOWN_ADDRESS`, `ACTOR_STOPPED`, `UNKNOWN_NODE`, `TRANSPORT_FAILED`, `AUTH_FAILED`, `CLUSTER_MISMATCH`, `RATE_LIMITED`, `SEND_TIMEOUT`, `DATA_NOT_FOUND`, `STORE_UNAVAILABLE`, `DELIVERY_FAILED`, `POOL_EXHAUSTED`, `INVALID_INPUT`, `ISOLATE_CLOSED`.

Always check `isOk` / `isErr` (or `match(result, { Ok, Err })`) before reading `.value` (including `ctx.state.get`, `ctx.write`, `ctx.data.get`, `actor.use`).

## Shared memory (Tier 2)

For large local payloads, write once and read with `use()` so boxes are always released even if your reader throws:

```ts
// Inside actor
const written = await ctx.write("report", { rows: [1, 2, 3] }, { share: "owner" });
// Auto-infers type: Uint8Array -> "binary", string -> "string", else -> "json"

// On subscriber (or inside another authorized actor with ctx.use)
const rows = actor.use(msg, (reader) => reader.json() as { rows: number[] });
if (rows.isOk) {
  println(rows.value.rows);
}
```

Share policies: `"owner"` (default), `"group"`, `"linked"`, or `readonly ActorId[]`.

## Isolates (`createVm`, `createWasm`) & `{ file }` sources

All three runtimes accept `{ file: "./path" }` in place of inline code:

```ts
const actor = supervisor.spawn({ file: "./workers/job.ts" });
const vm = createVm({ file: "./workers/untrusted.ts" });
const py = createWasm({ file: "./workers/stats.py" }); // infers runtime: "python"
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

Python guest handlers define `def on_message(self, msg, ctx):` and call `self.send("tag", data)` or `ctx.stop()`.

## Clusters, supervision, resources, tasks, scheduling, persistence

- **Clusters**: `createCluster({ name, transport: { type: "socket.io" | "http", listen, peers }, auth: { secret } })` (secret >= 16 bytes). Bind via `createSupervisor({ node, cluster })`.
- **Supervision**: `supervisor.createGroup({ strategy: "one-for-one" | "one-for-all" | "rest-for-one", retry })`, `actor.link(other)`, `actor.monitor(other)`, `group.stopAll()`, `supervisor.stop(target)`.
- **Resources & capabilities**: declare `resources` on `createSupervisor`; enable `capabilities: { enforce: true }` and pass `createCapability({ resource, methods, maxUses, expiresAt })` at spawn. Share/transfer/extend via `ctx.capabilities`.
- **Tasks**: `ctx.task(name, (signal) => ..., { timeout, retry })` settles as a `"task-settled"` message; cancel with `ctx.stopTask(name)`.
- **Data refs**: `supervisor.data.put(value, { ttlMs })` / `ctx.data.get(ref)` (requires a cluster).
- **Scheduling**: `createScheduler()` -> `every(ms, fn)`, `at(when, fn)`, `cron(expr, fn, { timezone })`, `stop()`.
- **Persistence**: `createStore({ path })` -> `createSupervisor({ node, store })` -> `ctx.state.get/set/delete/keys` (returns `FutureResult`).

## Conventions agents should follow

- Actor and VM callbacks are serialized: never reference outer closure variables inside them. Pass data in messages or use `{ file }`.
- Always include a `_` fallback arm when matching `Message` objects.
- Prefer `actor.use(msg, fn)` / `ctx.use(msg, fn)` over manual `read` + `release`.
- Branch on `result.category` (UPPER_SNAKE_CASE string), not on `result.error` text.
- No classes: factories and plain objects only.
- Clean up resources in tests and scripts: `await supervisor.shutdown()`, `await cluster.close()`, `await vm.stop()`, `await wasm.stop()`, `store.close()`, `scheduler.stop()`.
