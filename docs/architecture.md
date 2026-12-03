# Architecture

How Future runs worker actors, WASM isolates, VM processes, shared memory pools, and `slang-ts` integration

## Execution model

An actor is a mailbox-driven unit of execution with its own address, lifecycle, and supervision record. Pass an inline callback or `{ file: "./handler.ts" }` to declare its body.

- **Worker actors (`supervisor.spawn`):** every supervisor actor runs in its own worker thread. Inline callbacks are serialized into `src/future/worker-bootstrap.ts`; file sources import their default handler directly.
- **WASM isolates (`createWasm`):** runs JavaScript (default), Python, or compiled WASI/WASIX `.wasm` binaries inside a sandboxed WebAssembly isolate with deny-by-default permissions and framed JSON messaging over stdio.
- **OS process VMs (`createVm`):** runs untrusted JavaScript in a dedicated subprocess through `src/future/vm-bootstrap.ts` for hard OS memory and crash boundaries.

An actor's isolation level is fixed at creation; choosing a stricter boundary means creating it with `createWasm` or `createVm`.

### Actor caps

One supervisor node allows `2`, `4`, `8`, `16`, or `32` user actors, defaulting to the machine's usable parallelism rounded up to that tier. Framework-owned internal actors (the cluster data cache) sit outside the user budget. Scale across more workers by running additional supervisor nodes in a cluster.

### Serialization and crash safety

- Serialized inline bodies cannot capture outer variables; state arrives through messages, `self`, and `ctx`.
- Before evaluation, serialized bodies are validated against dangerous patterns (`require(`, `process`, `globalThis`, `import(`, `eval(`, `Function(`).
- Worker `exit` and `error` handlers detect unexpected crashes, reclaim shared boxes and tasks, and trigger group supervision automatically.

## Memory pool and state machine

Each supervisor allocates a fixed-size pool of `SharedArrayBuffer` data boxes for Tier 2 payloads. The buffer stores raw bytes only; the supervisor tracks metadata in plain `BoxEntry[]` objects on the main thread with no CAS operations or atomic lock contention:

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
