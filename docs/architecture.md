# Architecture

**Category:** Concept

## Intent

Document the internal architecture of future: worker-thread actor execution, WASM isolates, VM processes, actor caps, memory pool design, state machine, performance characteristics, and integration with slang-ts.

## Responsibilities

- Worker-thread actor execution, WASM isolates, and VM processes
- Serialized bodies and `{ file }` handlers for worker, WASM, and VM
- Actor caps per supervisor node
- Shared memory pool management (data boxes, no state board)
- State machine (FREE to WRITING to READY to FREE)
- Performance characteristics and isolation guarantees
- Integration with slang-ts for functional patterns

## Non-Goals

- Does not cover Tier 1 and Tier 2 communication details (see [Shared Memory](https://github.com/nile-js/future/blob/main/docs/shared-memory.md))
- Does not cover supervision strategies (see [Supervision](https://github.com/nile-js/future/blob/main/docs/supervision.md))
- Does not cover diagnostics configuration (see [Diagnostics](https://github.com/nile-js/future/blob/main/docs/diagnostics.md))
- Does not cover WASM isolate permissions and polyglot runtimes (see [WASM Isolates](https://github.com/nile-js/future/blob/main/docs/wasm.md))

## Execution Model

An actor is a mailbox-driven unit of execution with its own address, lifecycle, and supervision record. The function or `{ file }` module passed to `spawn` is its body.

Every supervisor actor runs in its own worker thread. The supervisor serializes inline callbacks with `fn.toString()` (or passes a resolved file path for `{ file }` sources) to a worker bootstrap file. `createWasm` runs JS (default), Python, or compiled WASI/WASIX `.wasm` binaries inside a sandboxed WebAssembly isolate with deny-by-default permissions and framed JSON messaging over stdio. `createVm` declares an isolated OS process through the same serialization or `{ file }` import. An actor's isolation level is fixed at spawn; moving to a stricter level means a new declaration.

A supervisor node, one cluster member, allows 2, 4, 8, 16, or 32 user actors. The default is the machine's usable parallelism rounded up to that set. The hidden data actor is outside the budget. Additional clusters run as additional supervisor nodes with their own caps.

Key properties:
- Actor bodies are closure-free: serialization removes outer variables, so state arrives through the message, `self`, and `ctx`.
- The worker bootstrap file is at `src/future/worker-bootstrap.ts`
- Body validation: both the initial worker init and child spawn requests validate serialized bodies against dangerous patterns (`require(`, `process`, `globalThis`, `import(`, `eval(`, `Function(`)) before evaluation. This prevents code injection.
- Worker crash detection: `worker.on("exit")` and `worker.on("error")` handlers in the spawn path automatically terminate the actor and clean up resources if the worker thread crashes (uncaught exception, OOM, segfault).

## Memory Pool

Each supervisor has a fixed-size memory pool of SharedArrayBuffer data boxes. There is no state board, no Int32Array for box states, no BigInt64Array for leases. The SAB is raw byte storage only.

All state tracking uses supervisor-side `BoxEntry[]` plain objects:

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

Box identity is an index into `BoxEntry[]`, wrapped in an opaque `Lock` type:

```typescript
type Lock = { readonly boxIndex: number; readonly epoch: number };
```

The epoch prevents use-after-free: when a box is recycled and reassigned, old handles with a stale epoch are rejected.

## State Machine

```
FREE -> WRITING -> READY -> FREE
```

- **FREE:** Box available for assignment. No writer. No data.
- **WRITING:** One writer assigned. Worker copies data into the SAB segment. Mutable.
- **READY:** Data committed. Immutable. `refCount` tracks active readers.
- **Transition to FREE:** When `refCount` reaches 0 (all readers released), the box returns to FREE.

All transitions are deterministic and managed by the supervisor in response to worker protocol messages. No CAS operations. No atomic contention.

## Performance Characteristics

**Concurrency Model:**
- Every actor gets its own worker thread and event loop; VMs get their own process.
- Write-once shared memory removes atomic contention entirely
- No CAS operations on the SAB
- Box state tracked in plain `BoxEntry[]` objects on the supervisor side
- Heartbeat system enables automatic recovery from stalled execution

**Fault Tolerance:**
- Lease expiration prevents indefinite resource holding
- Supervision strategies control failure blast radius
- Linking enables cascading termination for dependent actors
- Monitoring provides failure notification without forced termination
- Worker, WASM, and VM isolation keeps crashes away from the main process.

**Isolation Guarantees:**
- Worker and VM actors run with serialized or file-loaded bodies in a separate thread or process.
- WASM isolates run JS, Python, or `.wasm` binaries in sandboxed linear memory with deny-by-default network, filesystem, and environment permissions.
- Resource access mediated through serialized intent packets
- Immutable shared memory after commit
- Actor termination includes guaranteed buffer cleanup
- Failure domains bounded by supervision tree structure

## slang-ts Integration

future re-exports [slang-ts](https://github.com/Hussseinkizz/slang), an external TypeScript library that provides functional patterns:

- `Result` and `Option` types for explicit error handling
- `match()` from slang-ts for pattern matching on `Result`/`Option` (dispatches on `.type`)
- `match()` from future for dispatch on message objects (dispatches on `.msg` tag, wraps slang's `matchAll`)
- `matchAll()` for dispatch on primitive keys (strings/numbers/atoms)
- `safeTry()` for error propagation without try/catch
- `println()` for structured logging
- `pipe()` for function composition

> **Two `match` functions:** our root barrel exports future's message-tag `match`
> (explicit export wins over the star-re-export). slang-ts's Result/Option
> `match` stays importable directly from `"slang-ts"`.

All `ctx.write()` calls return `Result<Lock, string>`. Inside a worker or VM,
helper functions are not in scope (the body is serialized), so handle the result
with plain checks:

```typescript
const writeResult = await ctx.write({ msg: "r", type: "json", data });
if (writeResult.isOk) {
  const lock = writeResult.value; /* use lock */
} else {
  println("Pool exhausted:", writeResult.error);
}
```

Message dispatch: `Message` objects carry a `msg` tag field. Use future's
`match`. Inside serialized worker and VM bodies it is a bare global, as is
`ctx.match`, since no import is possible there. On the main thread, import it:

```typescript
actor.subscribe((msg) => {
  match(msg, {
    progress: (m) => println("Progress:", m.data.percent),
    done: (m) => { /* handle done */ },
    _: (m) => println("unknown message:", m.msg),
  });
});
```
