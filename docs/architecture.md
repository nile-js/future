# Architecture

How Future runs worker actors, WASM isolates, VM processes, shared memory pools, and `slang-ts` integration

## Execution model

An actor is a mailbox-driven unit of execution with its own address, lifecycle, and supervision record. Pass an inline callback, a stringified handler source, or `{ file: "./handler.ts" }` to declare its body.

- **Standalone actors (`createActor`):** runs a single isolated actor thread without creating a supervisor manually. Ideal for isolated work or a persistent background sidecar (`{ pool: true }`) or warm pool (`{ pool: 4 }`).
- **Supervised actors (`supervisor.spawn`):** every supervisor actor runs in its own worker thread with supervision groups, shared resources, durable state, Tier 2 shared memory, and cluster routing. Inline callbacks and strings are evaluated inside `src/future/worker-bootstrap.ts`; file sources import their default handler directly.
- **Unified isolates (`createIsolate`):**
  - `type: "wasm"` (default, also exported as `createWasm`): runs JavaScript, Python, or compiled WASI/WASIX `.wasm` binaries inside a sandboxed WebAssembly isolate with deny-by-default permissions and framed JSON messaging over stdio.
  - `type: "vm"` (also exported as `createVm`): runs untrusted JavaScript in a dedicated OS subprocess through `src/future/vm-bootstrap.ts` (`Bun.spawn` on Bun, `node:child_process` `fork()` on Node.js) for hard OS memory and crash boundaries.

### Persistent sidecars and warm pools (`pool`)

Pass `pool` to `createActor`, `supervisor.spawn`, `group.spawn`, `createIsolate`, `createVm`, or `createWasm`:

- `pool: true`: keeps 1 warm persistent instance (sidecar) with FIFO queueing and automatic replacement on crash or timeout.
- `pool: N`: keeps `N` warm instances and distributes incoming work across free slots.
- `pool: { size, maxQueue, timeout, recycleAfter }`: customizes concurrency (`size`), queue bound (`maxQueue`, failing fast with `POOL_EXHAUSTED`), default per-job `timeout`, and periodic rotation after `recycleAfter` completed jobs.

Every actor and isolate exposes `stats()` (`{ size, busy, idle, queued, maxQueue?, completed, replaced }`) and `"busy"`, `"idle"`, and `"queue"` events on `on()`. Named pooled actors on a supervisor automatically load-balance local and remote `send(..., { to })` deliveries across their warm slots.

An actor's isolation level is fixed at creation; choosing a stricter boundary means creating it with `createIsolate(source, { type: "wasm" })` or `createIsolate(source, { type: "vm" })`.

### Runtime support

`@nilejs/future` runs on both **Bun 1.4.5+** and **Node.js 22.5+** (Node.js 24+ recommended). Built-in SQLite (`bun:sqlite` or `node:sqlite`), worker threads (`node:worker_threads`), child processes (`Bun.spawn` or `node:child_process` `fork()`), and HTTP/Socket cluster transports work across both runtimes with no native build steps.

### Actor caps

One supervisor node allows `2`, `4`, `8`, `16`, or `32` user actors, defaulting to the machine's usable parallelism rounded up to that tier. Framework-owned internal actors (the cluster data cache) sit outside the user budget. Scale across more workers by running additional supervisor nodes in a cluster.

### Serialization and crash safety

- Serialized inline bodies cannot capture outer variables; state arrives through messages, `self`, and `ctx`.
- Before evaluation, serialized bodies are validated against dangerous patterns (`require(`, `process`, `globalThis`, `import(`, `eval(`, `Function(`).
- Worker `exit` and `error` handlers detect unexpected crashes, reclaim shared boxes and tasks, and trigger group supervision automatically.

## Memory pool and state machine

Each supervisor allocates a fixed-size pool of `SharedArrayBuffer` data boxes for Tier 2 payloads. The data buffer stores raw bytes only; a compact companion slot table (`12 bytes` per box) allows uncontended writes to claim a free box atomically in 2 hops and encode directly into the buffer, falling back to the supervisor's FIFO queue when every box is busy. Metadata (`BoxEntry[]`, leases, reader counts, and access control) lives on the main thread:

```typescript
type BoxEntry = {
  state: "FREE" | "WRITING" | "READY";
  from: ActorId;
  msg: string;
  type: FmtType;
  share: ShareConfig;
  refCount: number;
  expiresAt: number;
  writer: ActorId | null;
  readers: Set<ActorId>;
  epoch: number;
};
```

Box handles wrap an index and generation counter:

```typescript
type Lock = { readonly boxIndex: number; readonly epoch: number };
```

State transitions follow a single deterministic cycle:

```text
FREE -> WRITING -> READY -> FREE
```

- **FREE:** available for assignment, no writer, no data.
- **WRITING:** one writer copies bytes into the box segment; concurrent writers wait in a FIFO queue.
- **READY:** committed and immutable; `refCount` tracks active readers.
- **FREE again:** when `refCount` reaches zero or the lease expires, the epoch increments and the box returns to the pool. Stale epochs are rejected on read or release.

## `slang-ts` integration and `@nilejs/future/fp`

Future re-exports [`slang-ts`](https://github.com/Hussseinkizz/slang) utilities (`Ok`, `Err`, `option`, `safeTry`, `matchAll`, `println`, `pipe`, `superPromise`, and more) plus Future's unified `match` under `@nilejs/future/fp` as well as from the root `@nilejs/future` entry.

`match(value, handlers)` dispatches on:

- `Result` (`Ok` / `Err`)
- `Option` (`Some` / `None`)
- `Message` (string/number `.msg` tags with a required `_` fallback)

Inside serialized worker, VM, and JS WASM callbacks, `match` and `ctx.match` are injected automatically.

```typescript
const writeResult = await ctx.write("report", { n: 1 });

match(writeResult, {
  Ok: (ok) => self.send("saved", { box: ok.value.boxIndex }),
  Err: (err) => self.send("error", { category: err.category, reason: err.error }),
});
```

## See Also

- [Messaging](./messaging.md)
- [Shared Memory](./shared-memory.md)
- [Supervision](./supervision.md)
- [WASM Isolates](./wasm.md)
- [Diagnostics](./diagnostics.md)
