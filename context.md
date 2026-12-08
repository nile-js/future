# Project Context: @nilejs/future

## Overview
High-performance actor runtime and task primitives for Typescript, inspired by Erlang. Isolates execution in worker threads with automatic cleanup, two-tier communication, supervision trees, auto-restart, and configurable diagnostics. Actors communicate via immutable messages routed through per-actor inboxes. Tier 2 uses zero-copy SAB boxes with supervisor-managed state — no CAS, no READING state, no atomic contention. Key features: epoch-based Lock prevents use-after-free, FIFO write queue when boxes exhausted, ShareConfig authorization (owner/group/linked/explicit), per-actor inbox queues with deterministic delivery.

## Key Files
| File | Purpose |
|------|---------|
| `src/future/types.ts` | All type contracts. Import from here. |
| `src/future/memory-pool.ts` | SharedArrayBuffer data boxes (no state board, no CAS) |
| `src/future/pubsub.ts` | Tier 1 message bus + Worker message channel |
| `src/future/source-utils.ts` | Zero-dependency `isFileSource` + `hasDangerousCallbackPattern` shared across workers, VMs, supervisors, WASM |
| `src/future/worker-bootstrap.ts` | Worker thread entry point |
| `src/future/actor.ts` | ActorRef factory |
| `src/future/supervisor.ts` | createSupervisor factory (core orchestrator, inbox routing, auth) |
| `src/future/resource-manager.ts` | Proxy-based intent relay |
| `src/future/strategies.ts` | Supervision restart strategy types + selectors |
| `src/future/restart.ts` | Backoff calculation + retry orchestration |
| `src/future/group-manager.ts` | Group state tracking + auto-restart |
| `src/future/diagnostics.ts` | Configurable metrics collector with sampling |
| `src/future/vm.ts` | createVm factory — isolated OS subprocess for untrusted code (callback or `{ file }`) |
| `src/future/vm-bootstrap.ts` | VM subprocess entry point (process.on("message")/process.send IPC, file import) |
| `src/future/wasm/index.ts` | createWasm factory — sandboxed WASM isolate (JS default, Python, raw WASI binary, `{ file }`) |
| `src/future/wasm/protocol.ts` | `\x1e`-prefixed NDJSON codec, Zod frame validation, 1 MiB cap, stray stdout filter |
| `src/future/wasm/backend.ts` | Internal `WasmBackend` + refcounted lazy `@wasmer/sdk/node` client (optional peer dep) |
| `src/future/wasm/fs-sync.ts` | Safe `/workspace`-anchored host-to-sandbox FS seeding + optional `syncOnClose` |
| `src/future/wasm/js-guest.ts` | Embedded `/workspace/_future_guest.mjs` (callback/module loader, `self`/`ctx`/`match`) |
| `src/future/wasm/python-guest.ts` | Embedded `/workspace/_future_guest.py` (`on_message(self, msg, ctx)` shim) |
| `src/future/match-msg.ts` | Unified `match()` for `Result`, `Option`, and `Message` (import / `ctx.match` / worker global) |
| `src/future/task-notify.ts` | Settle-notification for actor-owned SuperPromises in the worker ctx |
| `src/future/errors.ts` | `actorErr`/`actorOk`/`actorFail`/`toFutureError` — slang-aligned `FutureResult` (`.error` human, `.category` UPPER_SNAKE, `.raw` cause) |
| `src/future/envelope.ts` | zod wire schema, canonical JSON, HMAC sign/verify, replay cache, rate limiter |
| `src/future/send-policy.ts` | `SendPolicy` (`timeout`, `retry`, `delay`, `defer`) powered by `slang-ts` `superPromise` |
| `src/future/cluster.ts` | `createCluster` — `"socket"` (WebSocket via socket.io) + `"http"` transports, auth handshake, routing |
| `src/fp.ts` | `@nilejs/future/fp` subpath re-exporting `slang-ts` + unified `match` |
| `src/future/fan-out.ts` | `runFanOut` — bounded concurrency reactive dispatch over `send`, ordered `FanOutReport` |
| `src/future/capability.ts` | `createCapability`, matching/usable checks, monotonic `extendCapability` |
| `src/future/data-cache.ts` | Bounded TTL JSON cache backing data refs |
| `src/future/scheduler.ts` | `createScheduler` — timers + node-cron schedules |
| `src/future/store.ts` | `createStore` — `bun:sqlite` key-value store for `ctx.state` |
| `src/future/fmt-utils.ts` | `createFormatUtils` used by worker-bootstrap |
| `src/future/index.ts` | Barrel export for future domain |
| `src/index.ts` | Re-exports slang-ts |
| `index.ts` | Root entry — exports future + slang-ts |
| `src/future/limits.ts` | Actor caps: allowed 2/4/8/16/32, CPU-derived default, validation |
| `tsdown.config.ts` | Build config: `index`, `worker-bootstrap`, `vm-bootstrap` entries; ESM, declarations |

## Conventions
- **No classes**. Factory functions only. `createSupervisor()` returns plain object with methods.
- **Named params**: `{ name, email }` not `(name, email)`.
- **Max 400 LOC/file** (supervisor.ts may exceed as core orchestrator — acceptable exception).
- **`type` over `interface`**. Ban `enum`.
- **JSDoc** for all public APIs. Explain WHY not what.
- **`safeTry`** for error handling. No raw try/catch.
- **`.filter().map()`** over for loops where possible.
- **Explicit return types** on public functions.
- **Domain folders with barrel `index.ts`**.

## Dependencies
- `slang-ts` — Result, Option, match, matchAll, safeTry, pipe, atom, println, panic
- `zod` — resource schema validation + remote envelope schema
- `socket.io` / `socket.io-client` — WebSocket cluster transport (works on Bun 1.4.5)
- `node-cron` — cron schedules in the optional scheduler
- `node:worker_threads` — worker threads (Bun has full compatibility)
- `node:crypto` — HMAC envelope auth + capability ids
- `bun:sqlite` — opt-in durable `ctx.state` store (Bun built-in)
- `node:http` + `Bun.serve` — cluster listeners
- `tsdown` 0.23.7 (dev) — bundling and declaration output
- `typescript` 7.0.2 (dev) — typecheck and declarations

## Architecture

### Execution Model
- **Worker default**: every supervisor actor body is serialized via `fn.toString()` and runs in its own `node:worker_threads` Worker. The worker reconstructs with `new Function('return ' + serialized)()`.
- **`createVm`**: the body is serialized into an OS process.
- **Outer scope**: both worker and VM bodies are serialized and cannot capture outer variables. State arrives via `msg`, `self`, and `ctx`.
- **Isolation is fixed at spawn**: an actor cannot change level. Moving to a stricter level means spawning a new actor.
- **Actor caps**: `maxActors` is one of 2, 4, 8, 16, 32 per supervisor node. Default is `availableParallelism()` rounded up to that set, capped at 32. The hidden data actor is outside the budget. More clusters = more supervisor nodes.
- Worker bootstrap file: `src/future/worker-bootstrap.ts`
- **ctx.spawn**: Worker can request main thread to spawn child actors via `SPAWN_CHILD` message
- **Callback validation**: Both `handleInit` (worker) and `SPAWN_CHILD` (main) validate callback strings against dangerous patterns (`require(`, `process`, `globalThis`, `import(`, `eval(`, `Function(`) before `new Function()` evaluation. Prevents code injection.
- **Worker crash detection**: `worker.on("exit")` and `worker.on("error")` handlers in `spawnActor` automatically terminate the actor and clean up resources if the worker thread crashes (uncaught exception, OOM, segfault).

### Two-Tier Communication
- **Tier 1 (Control)**: `postMessage` — signals, status updates, heartbeats, resource intents, pubsub, child spawn, inbox delivery
- **Tier 2 (Data)**: `SharedArrayBuffer` — zero-copy large data transfer. Workers write to assigned boxes, data is immutable after commit. No CAS. No atomic contention.

### Message Shape
```typescript
type FmtType = "json" | "string" | "binary" | "cbor";

type ActorAddress = { cluster?: string; node: string; actor: string }; // routable, serializable

type Message = {
  msg: string;           // Tag for match() dispatch
  type?: FmtType;        // Required for Tier 2. Absent for Tier 1 (json assumed)
  data?: unknown;        // Tier 1: deserialized JSON. Tier 2: absent (use handle + ctx.read)
  handle?: Lock;         // Tier 2 SAB reference. Absent for Tier 1
  from: ActorAddress;    // Auto-injected by supervisor. Sender never sets this.
};
```

### Memory Pool Layout (per supervisor)
- **Data Boxes only**: `Uint8Array[poolSize * boxSize]` — fixed-size segments
- **No State Board**. No `Int32Array` for box states. No `BigInt64Array` for leases.
- All state tracking moves to supervisor-side `BoxEntry[]` plain objects.
- No CAS operations on the SAB. The SAB is raw byte storage only.

### Supervisor-Side State Tracking
```typescript
type BoxEntry = {
  state: "FREE" | "WRITING" | "READY";
  from: ActorId; msg: string; type: FmtType; share: ShareConfig;
  refCount: number; expiresAt: number; writer: ActorId | null;
  readers: Set<ActorId>; epoch: number;
};
```

Box identity is an index into `BoxEntry[]`, wrapped in an opaque `Lock` type with epoch:
```typescript
type Lock = { boxIndex: number; epoch: number };
```
The `epoch` prevents use-after-free: if a box is recycled and reassigned, old handles with a stale epoch are rejected.

### State Machine
```
FREE → WRITING → READY → FREE
```
- **FREE**: Box available for assignment. No writer. No data.
- **WRITING**: One writer assigned. Worker copies data into SAB segment. Mutable.
- **READY**: Data committed. Immutable. `refCount` tracks active readers. No READING state.
- **Transition to FREE**: When `refCount` reaches 0 (all readers released), box returns to FREE.

All state transitions are deterministic and managed by the supervisor in response to worker protocol messages. No CAS. No atomic operations on data.

### Write Flow (Tier 2)
1. Worker calls `ctx.write(msg, data, options?)` (auto-infers `type` from `data` and auto-encodes) → sends `WRITE_REQUEST` to main thread
2. Main thread finds FREE box (or queues in FIFO write queue if none available), sets `BoxEntry.state = WRITING`, assigns writer, increments epoch
3. Main thread sends `WRITE_GRANTED { lock: { boxIndex, epoch } }` to worker
4. Worker copies data into SAB segment at `lock.boxIndex`, strips trailing null bytes
5. Worker sends `COMMIT { lock }` → main marks `BoxEntry.state = READY`, computes `expiresAt`, routes to authorized inboxes
6. Main thread delivers `INBOX { handle, from, msg, type }` to authorized readers

### Read Flow (Tier 2)
1. Reader receives `INBOX` message with `handle`, `from`, `msg`, `type`
2. Preferred: `ctx.use(msg, fn)` / `actor.use(msg, fn)` / `group.use(msg, fn)` reads, invokes `fn(reader)`, and always calls `release(msg.handle)` in `finally`, returning `FutureResult<R>`
3. Manual: `ctx.read(m)` → returns chainable decoder `{ json(), string(), binary(), cbor(), raw() }` or `null` if no handle, followed by `ctx.release(handle)` → sends `RELEASE { lock }` to main
4. Main decrements `refCount`. If 0 → box FREE, serve write queue if pending.

### Per-Actor Inbox
```typescript
type InboxEntry = {
  handle: Lock; from: ActorAddress; msg: string; type: FmtType;
};
const inboxes: Map<ActorId, InboxEntry[]>;
```
- Supervisor routes messages to actor inboxes based on `share` authorization
- When actor completes current message handler, supervisor delivers next inbox entry via `INBOX` protocol message
- Inbox entries hold Lock references, not data copies

### Authorization Model (ShareConfig)
- `"owner"` (default): Only the writer actor can read. Main-thread subscribers can always read.
- `"group"`: All actors in the same supervision group can read.
- `"linked"`: Actors linked to the writer can read (bi-directional and uni-directional links).
- Explicit `ActorId[]`: Only specified actor IDs can read.
- Enforcement: Supervisor checks `readers` set in `BoxEntry` on every `INBOX` delivery. Unauthorized read attempts are silently dropped.

### Resource Manager
- `ctx.resources.db.query()` → Proxy intercepts → `RESOURCE_REQUEST` → main thread validates (Zod) → executes handler → `RESOURCE_RESPONSE`
- `release` is reserved for internal shutdown cleanup: actors cannot invoke `ctx.resources.<name>.release()`.
- On `await supervisor.shutdown()`, all actors are stopped first, then `releaseAll()` invokes every resource's `release()` hook once; if one hook throws, the error is contained so remaining hooks still run. Individual `actor.stop()` calls never invoke `release()`.

### Lease System
- `expiresAt` computed at COMMIT time and stored in `BoxEntry`
- Reset when a new reader acquires a handle to a READY box
- Opportunistic cleanup: on ANY actor-supervisor interaction (`self.emit`, `ctx.write`, `ctx.release`, `ctx.heartbeat`, resource call), check all `BoxEntry` entries for expired leases
- Lease expiry: force-release all reader refs, set box FREE, terminate writer if in WRITING state, serve write queue
- No `setTimeout` overhead. Cleanup is deterministic and interaction-driven.

### Supervision & Auto-Restart
- **Root group**: Every supervisor has an implicit root supervision group. `supervisor.spawn()` registers actors here automatically.
- **Groups**: `supervisor.createGroup({ strategy, retry })` creates additional supervision groups with override configs.
- **Strategy enforcement**: On actor crash (not user shutdown), supervisor applies strategy:
  - `one-for-one`: Restart only failed actor
  - `one-for-all`: Restart ALL actors in group
  - `rest-for-one`: Restart failed actor + all actors spawned after it
- **Retry with backoff**: Configurable `max` retries, `backoff` type (`exponential`, `linear`, `fixed`), `delayMs`
- **Unlimited restarts**: When retry is not configured, actors are always restarted (no budget limit).
- **Cascade failure**: If retry budget is exhausted, terminate entire group.
- **Callback storage**: Group manager stores original callbacks + configs for respawn

### Diagnostics
- Configurable via `diagnostics: { enabled, sampleRate, track: {...} }`
- Per-metric toggles: actorLifetimes, startTimes, processLifetimes, writeQueueDepth, messageLatency, bufferUtilization, heartbeatIntervals, resourceCallLatency, authorizationEvents, inboxDepth, refCountHistory
- Sampling: `Math.random() < sampleRate` gates tracking
- Uses `performance.now()` for timing
- Zero-cost when disabled (no-op collector)

## Important Patterns
- **Outer scope is unavailable**: worker and VM bodies are serialized, so they cannot capture outer variables. State arrives via `msg`, `self`, and `ctx`. Isolation is fixed at spawn; moving levels means a new declaration.
- **Worker and VM termination = true kill** via `worker.terminate()` or subprocess close. In-process execution does not exist.
- Supervision strategies: `one-for-one` (default), `one-for-all`, `rest-for-one`.
- Linking = bi-directional suicide pact. Monitoring = uni-directional notification.
- **Max actors**: Enforced at spawn time.
- **Unified actor-centric verb model (zero inversion)**:
  - **`receive(msg, data?, policy?)`** = push a message **IN / within** (`actor.receive`, `vm.receive`, `wasm.receive` deliver into the actor/isolate; `self.receive` inside an actor enqueues a message onto its own mailbox). Sync `FutureResult<void>` without policy; `Promise<FutureResult<void>>` when a `SendPolicy` is supplied.
  - **`send(msg, data?, options?)`** = send a message **OUT to others** (`self.send` broadcasts out to `on("msg", ...)` listeners, or routes to `{ to }` when options are given; `ctx.send(msg, data, { to, ...policy })` and `supervisor.send(msg, data, { to, ...policy })` deliver directed messages).
  - **`on(event, fn)`** = react to events (`"msg" | "start" | "exit" | "error"`) on `actor`, `vm`, `wasm`, and `supervisor`, returning an unsubscribe `() => void`. `"start"` replays via microtask if attached after initialization while still live.
  - **`stop()`** = stop immediately and reclaim resources (`actor.stop()`, `vm.stop()`, `wasm.stop()`, `supervisor.stop(target)`, `group.stopAll()`, `ctx.stop()`, `ctx.stopTask(name)`).
- **Delivery policies (`SendPolicy`)**: `{ timeout?, retry?, delay?, defer? }` inspired by `slang-ts` `superPromise`, eliminating manual `setTimeout` timers. `timeout` stops hung local actors/VMs/WASM isolates automatically and resolves to `SEND_TIMEOUT`; `retry` + `delay` retries failed deliveries (never retries timeouts/aborts); `defer` waits on any `AbortSignal` (`createSignal()`, `superPromise().done`).
- **No leaky transport abstraction**: cluster transport `type` is `"socket" | "http"` (never expose `"socket.io"` in public API or prose; list `socket.io` only in dependency/supply-chain tables).
- **Named types over inline anonymous casts**: declare named `type` definitions (`type EmailAlert = ...`) before casting `m.data as EmailAlert` across code, tests, and docs.
- **README & docs philosophy**:
  - Tagline everywhere: `"High-performance actor runtime and task primitives for Typescript, inspired by Erlang."`
  - README order: Intro → Install (with `@nilejs/future/fp`) → Why Future? → Key Concepts (using human workspace/manager/employee analogies) → Constraints → Choose by what you want to solve → lean single-concept sections linking to `docs/*.md` → Benchmarks → API at a glance → Supply-chain transparency → Documentation / Agent skill / License. Keeping Supply-chain transparency near the end keeps Install fast while preserving full dependency auditability.
  - Keep README lean: one focused concept + short commented snippet per feature; deeper reference lives in `docs/*.md`.
  - Follow `writing-guide.md` strictly: zero em dashes, zero `"that"` in prose, plain words, direct "we/you" voice.
- **Subpath `@nilejs/future/fp`**: `src/fp.ts` re-exports all of `slang-ts` (`match`, `Ok`, `Err`, `safeTry`, `superPromise`, `superRunner`, etc.) + unified `match` (`dist/fp.js` & `dist/fp.d.ts`). `@wasmer/sdk` is a direct dependency in `package.json`.
- **One-way reactive messaging**: no public `request` / `ctx.reply`. Every operation returns an immediate `FutureResult` acknowledging delivery/queuing; actor responses travel reactively via `ctx.send("tag", data, { to: msg.from })` or `self.send(...)`.
- **Config is zero-required**: `createSupervisor()` works — defaults `maxActors` from machine parallelism (2/4/8/16/32), `memory: { poolSize: 8, boxSize: "1mb" }`.
- **`ctx.write(msg, data, options?)`**: Tier 2. Auto-infers `type` (`Uint8Array` → `"binary"`, `string` → `"string"`, else `"json"`) and auto-encodes. Returns `Promise<FutureResult<Lock>>`. Immutable after commit.
- **`ctx.use(msg, fn)` / `actor.use(msg, fn)` / `group.use(msg, fn)`**: scoped Tier 2 read returning `FutureResult<R>` and always releasing `msg.handle`. `useSharedBox` wraps `fn(reader)` in `{ value }` to satisfy `slang-ts` `NestedValueGuard<R>`.
- **`ctx.read(m)`**: Returns chainable decoder `{ json(), string(), binary(), cbor(), raw() }` or `null`. Zero-copy from SAB. No async.
- **`ctx.release(handle)`**: Decrements ref count. If 0 → FREE.
- **`from` is always auto-injected** by supervisor. Sender never sets it.
- **`ActorAddress`** (`{ cluster?, node, actor }`) is the routable identity; `ActorId` stays the internal instance id. `actor` = stable `config.name` (unique per supervisor, preserved across supervised restart) or the instance id when unnamed. `supervisor.node` carries the node component (config `node`, else generated).
- **`ctx.send(msg, data, { to })` / `supervisor.send(msg, data, { to })`**: directed Tier 1 delivery by handle or address; returns `Promise<FutureResult<void>>`. On `Err`: `.error` is a plain-language human message, `.category` is an `UPPER_SNAKE_CASE` `FutureErrorCategory` (`UNKNOWN_ADDRESS`, `ACTOR_STOPPED`, `UNKNOWN_NODE`, `TRANSPORT_FAILED`, `AUTH_FAILED`, `CLUSTER_MISMATCH`, `RATE_LIMITED`, `SEND_TIMEOUT`, `DATA_NOT_FOUND`, `STORE_UNAVAILABLE`, `DELIVERY_FAILED`, `POOL_EXHAUSTED`, `INVALID_INPUT`, `ISOLATE_CLOSED`), and `.raw` holds `{ category, message }` non-enumerably. `Ok` = routed into a live actor's queue.
- **Supervision accepts addresses**: `link`, `monitor`, and `supervisor.stop` take an `ActorRef`/`ActorId` or an `ActorAddress` (`toAddress`/`resolveTargetId` in supervisor). Worker LINK/MONITOR messages carry `{ address, fromId? }`.
- **Clusters**: `createCluster({ name, transport, auth, policies })`; binding resolution actor → group → supervisor → none. Unclustered actors are node-local; cross-cluster sends Err `CLUSTER_MISMATCH`. Same-node targets stay node-local. Remote targets go through `"socket"` or `"http"` using one zod-validated, HMAC-signed `RemoteEnvelope`; receivers check sig, ts (±30s), replay id, cluster, allowlist.
- **Remote capability gap**: Tier 2/SAB never crosses a transport (wire `data` is JSON). Cross-node link/monitor/DOWN, retries, and node discovery are later phases. Transport failures are delivery errors, never actor deaths.
- **Capabilities**: `createCapability({ resource, methods?, expiresAt?, maxUses?, transferable?, shareable? })`; `ActorConfig.capabilities` grants at spawn; `SupervisorConfig.capabilities.enforce` opts into resource checks (default off). `ctx.capabilities.share/transfer/extend` — extension is monotonic and **debits the source's remaining uses**, so source + derived can never exceed the source budget; resource `"*"`→concrete, methods/expiry shrink, transfer/share only disabled. `maxUses` consumed per resource call; zero-balance records are unusable; holdings dropped on stop. Capabilities are supervisor-local; remote targets → `CLUSTER_MISMATCH`; cluster auth stays node-level HMAC.
- **Data refs**: `supervisor.data` / `ctx.data` `put/get/delete`; bounded JSON cache (`ClusterPolicies.dataCache`), served by a hidden **internal worker** (bypasses `maxActors`, uses private `__dataReply` round-trip hidden from public API); `DataRef { cluster, node, actor, key }` travels in messages. Cluster required; refs are bearer tokens; `DATA_NOT_FOUND`. Remote values travel as JSON (no Tier 2).
- **Scheduler**: `createScheduler()` with `every`, `at`, `cron(expr, handler, { timezone })`; `cron` delegates to `node-cron` (`timezone`, no-overlap); handler errors swallowed; `cancel`/`stop`.
- **Persistence**: `createStore({ path })` (`bun:sqlite`); `SupervisorConfig.store` enables `ctx.state.get/set/delete/keys`, namespaced by actor address (named actors recover; unnamed don't). JSON values; user-owned store; `STORE_UNAVAILABLE` when absent.
- **`fanOut`**: `supervisor.fanOut(msg, data, { to, dataFor?, concurrency? })` / `ctx.fanOut(...)` → `FanOutReport` (`results`, `fulfilled`, `failed`). Pure reactive dispatch over `send` with bounded concurrency; target failures captured per entry and never rejects.
- **DOWN payload** is `{ address, reason }`; its envelope `from` is `{ node, actor: "__system__" }`.
- **Unified `match(value, handlers)`** (`src/future/match-msg.ts`): dispatches on `slang-ts` `Result` (`Ok`/`Err`), `Option` (`Some`/`None`), AND Future `Message` (tag keys + required `_` fallback) without colliding with `slang-ts`. Available 3 ways: `import { match }`, `ctx.match`, bare `match` global inside serialized worker/vm/wasm-js callbacks.
- **`ctx.task(name, executor, opts?)`**: registers + starts a named slang `SuperPromise` inside the worker, returns it for direct await. Duplicate name aborts + replaces. Settle auto-sends a plain `task-settled { name, ok, value?, error? }` envelope to self; failure is a message, never actor death. `ctx.stopTask(name)` → boolean. Owned tasks are aborted on stop and die with the worker.
- **`matchAll(value, ...)`**: primitives only (strings/numbers/booleans/symbols/atoms) — dispatches on `valueOf()`. Message objects THROW ("Unsupported match all value type"). Never use on messages; use `match`.

## Testing
- **Use `bun test`** for the full TypeScript test suite (Bun has native TypeScript support in worker threads) and **`bun run test:node`** (`node tests/node-compat.mjs`) for the built-bundle Node.js 22.5+ / 24+ end-to-end compatibility suite.
- Tests in `tests/future/*.spec.ts` for future features (`actor-pool-isolate.spec.ts` covers `createActor`, `createIsolate`, stringified sources, and `pool`).
- Tests in `tests/*.spec.ts` for slang-ts utilities (re-exported).
- **566 Bun tests pass, 0 fail** (34 files) + **5/5 Node.js v24 compatibility checks pass with clean exit code 0**.

## Runtime Requirement
- **Bun 1.4.5+ AND Node.js 22.5+ (Node.js 24+ recommended)**.
- Actor and VM bootstraps resolve `.ts` from source in development and `.js` from `dist/` in the built package.
- `createStore` uses lazy `createRequire` to load `bun:sqlite` on Bun and built-in `node:sqlite` (`DatabaseSync`) on Node.js 22.5+.
- `createVm` / `createIsolate({ type: "vm" })` uses `Bun.spawn` on Bun and `node:child_process` `fork()` on Node.js (with `sanitizeNodeExecArgv` stripping eval flags from `process.execArgv`).
- `"http"` cluster transport uses standard `node:http` `createServer` in both runtimes.
- GitHub Actions CI (`.github/workflows/ci.yml`, originally contributed by `@GaspardKirira`) runs typecheck, build, `bun test`, and `bun run test:node` on Node 24.

## Documentation Status
- `README.md` — Approachable overview with `slang-ts`-style "Choose by what you want to solve" table, one actor, isolation levels, messaging/shared memory, unified `match`/errors, clusters, supervision, resources/capabilities, API at a glance, constraints, docs index, agent skill
- `docs/README.md` — Full documentation index (Concepts, Guides, Reference, Agent skill)
- `docs/messaging.md` — Universal `fn(msg, data?, options?)`, immediate `FutureResult` acks, reactive replies via `msg.from`, unified `match`, error categories (replaces archived `trash/request-response.md`)
- `docs/architecture.md` — Execution model, actor caps, memory pool, state machine, `slang-ts` integration
- `docs/shared-memory.md` — Tier 2 writes (auto-encode), scoped `use()`, manual read/release, `share`, leases, `ctx.fmt`
- `docs/supervision.md` — Strategies, groups, linking, monitoring, child actors, stopping, backoff
- `docs/diagnostics.md` — Configuration reference, sampling, per-actor and supervisor metrics
- `docs/resources.md` — Validated main-thread services and cleanup hooks
- `docs/transport.md` — `createCluster`, Socket.IO/HTTP transports, signing, policies, limits
- `docs/addressing.md` — Addresses, directed sends, supervision by address
- `docs/fan-out.md` — Bounded-concurrency reactive dispatch across many actors
- `docs/tasks.md` — Named actor computations and `task-settled` messages
- `docs/capabilities.md` — Resource authority, share, transfer, extend
- `docs/data.md` — Data references, cache bounds, remote resolution
- `docs/scheduling.md` — Timers and cron expressions
- `docs/persistence.md` — Durable actor state and recovery rules
- `docs/wasm.md` — Sandboxed WASM isolates (JS, Python, raw binary), `{ file }` sources, deny-by-default permissions
- `skill/SKILL.md` — Bundled agent skill shipped via `package.json` `files: ["dist", "skill"]`
- `spec.md` — Canonical spec (20 sections, 9 ADRs)
- `docs/ADR-006-bun-only-runtime.md` — Bun-only runtime decision
- `context.md` — Project context (this file)

## Known Limitations
- `ctx.read(m)` returns `null` for all decoders if `m.handle` is absent (Tier 1 message). Callers should check.
- `actor.read(m)` on main thread returns zero-copy SAB view. Caller must call `actor.release(handle)` after reading. Enables concurrent readers.
- Epoch-based Lock prevents use-after-free but adds small overhead on box recycling.
- Write queue blocks requesting worker until a FREE box available. If all boxes busy, writer stalls. Mitigate with sufficient `poolSize`.
- CBOR codec not implemented — throws on use. Can be configured via `codecs` in supervisor config.
- `ctx.fmt.alloc()` creates heap buffers (not SAB-backed). Data is copied into SAB on `ctx.write()`. JSDoc corrected.
- Resource proxy sends `args[0]` (first argument) to `resourceManager.execute`, not the rest array. Fixed from original `args` spread.
- **createVm is heavy**: real subprocess, JSON-serialized IPC, no Tier 2 across boundary. Deliberately limited (no actors/supervision) to prevent overuse. Prefer createSupervisor for normal workloads.
- **Worker resourceLimits** (Node parity): ⚠️ **NOT enforced on Bun 1.4.4+** — JSC has no per-VM heap ceiling, values accepted but no capping. Upstream tracking PR #32896. For hard memory isolation use createVm (OS process boundary).
- **slang-ts SuperPromise abort/timeout is cooperative** (verified in slang source: timeout fires the signal; executors ignoring it hang forever). Noted for upstream fix in slang — do not work around it in future.
- **slang-ts safeTry `{ throw: true }` re-throws synchronously** for sync callbacks (rejects for async ones). Non-Error thrown values become `Err(JSON.stringify(value))` (0.2.3), not `Err(String(value))`.
- **Bun IPC for VMs**: parent `Bun.spawn({ cmd, ipc: (msg) => ..., serialization: "json" })` + `child.send()`. Child side: `process.on("message")` / `process.send()` (Node fork-style). NOT `process.parentPort`.
- **Remote Tier 2 is impossible by design**: SAB handles never cross a transport; remote data is JSON, and large remote values use data refs.
- **Cluster auth is node-level HMAC**: any node holding the secret can claim any actor in the cluster. Capabilities govern resources on one supervisor.
- **No remote supervision yet**: cross-node link/monitor/DOWN is not implemented; transport failure is a delivery `Err`, never actor death.
- **No offline queue/retry**: sends while a peer is disconnected fail (`transport_failed`); HTTP replies require explicit `peers`. Requests are at-most-once — no automatic retry/queue; in-flight requests fail with `request_timeout`/`transport_failed`.
- **Build warning on TypeScript 7.0**: tsdown reports the `tsgo` declaration generator as deprecated and asks for TypeScript 7.1. Upgrade when 7.1 is published; the build still succeeds on 7.0.2.

## Recent Changes
- **Tier 2 fast-path atomic slot table & hot-path optimization:**
  - Added companion `slotSab` (`poolSize * 12` bytes: `[state: 0=FREE 1=WORKER_WRITING 2=SUPERVISOR, epoch, ownerNumId]`) passed alongside pure-data `memoryPool.sab` in `workerData`. Uncontended `ctx.write()` atomically claims a free slot (`Atomics.compareExchange`), writes directly via zero-allocation `TextEncoder.encodeInto` straight into `sabBytes`, and sends one `FAST_COMMIT` message (**2 thread hops instead of 4**), falling back seamlessly to supervisor FIFO `writeQueue` when full (with crash recovery on `terminateActor` via `ownerNumId`).
  - Added O(1) `activeBoxCount === 0` bailout in `checkLeases()`, cached immutable `CACHED_OK_VOID` in `actorOk()`, `pending.size > 0` fast-path guard in `createMessageChannel`, sync fast path in `deliverToCallback` (zero Promises/microtasks for sync actors), and skipped `pubSub.publish` when no supervisor subscribers exist.
  - Results on `bun run bench` (avg of 3 runs, `n=100`): Tier 2 `64 B` **230 us -> 80 us (-65%, 2.88x faster)**, `4 KB` **180 us -> 120 us (-33%, p95 -60%)**, `1 MB` raw 0-copy **283 us -> 180 us (5,375 ops/s, 5.38 GB/s, 11.9x faster than Tier 1)**; on Node v24.22.1, Tier 2 `4 KB` JSON dropped **212 us -> 108 us (-49%, p99 -70%)**.
- **`v1.1.0` (Node.js 22.5+/24+ support, `createActor`, `createIsolate`, unified `pool` option, target-first `send`/`fanOut`, security deps):**
  - Dual-runtime support for Node.js 22.5+/24+ and Bun 1.4.5+: `node:sqlite` (`DatabaseSync`) + `bun:sqlite` in `store.ts`; `node:child_process` `fork()` + `sanitizeNodeExecArgv` in `vm.ts` / `source-utils.ts`; `node:http` `createServer` for `"http"` cluster transport + socket/connection draining on `close()`; fixed zombie-worker-after-shutdown race in `supervisor.ts` / `group-manager.ts` (`shuttingDown` + `destroyAll()` + `channel.dispose()` + `worker.unref()`); added `"node:sqlite"` to `tsdown.config.ts` `neverBundle`; added permanent `tests/node-compat.mjs` (`test:node`) and wired Node 24 into `.github/workflows/ci.yml`.
  - Unified actor & isolate DX: added standalone `createActor(source, options?)` (`src/future/create-actor.ts`, zero manual supervisor needed) and unified `createIsolate(source, { type?: "wasm" | "vm", ... })` (`src/future/isolate.ts`, keeping `createWasm` and `createVm` exported). Extended `ActorSource` and `VmSource` to accept stringified handler source alongside callbacks and `{ file }`. Enriched unbound outer-variable `ReferenceError` messages with an actionable hint (`formatIsolatedRuntimeError`).
  - Target-first `send(target, msg, data?, policy?)` and `fanOut(targets, msg, data?, options?)` across `supervisor`, `ctx`, and `self` (with full backwards compat for `(msg, data, { to })`), flat `createCluster({ name, transport: "socket" | "http", listen, peers, secret })`, automatic cluster inheritance for remote `{ node, actor }` addresses on clustered supervisors/actors, `createStore("./path")` string shorthand, uniform `await actor.stop(): Promise<void>`, plain-function & optional-schema `resources`, `supervisor.use(msg, fn)` (with `handleCommit` publishing to `pubSub`), and human durations on `scheduler.every("5s", fn)`.
  - Self-healing `pool` option (`src/future/pool-runner.ts`): `pool?: boolean | number | PoolConfig` (`true` = persistent sidecar size 1, `N` = warm pool, `{ size, maxQueue, timeout, recycleAfter }`) uniformly across `createActor`, `supervisor.spawn`, `group.spawn`, `createIsolate`, `createVm`, and `createWasm`. Added `stats()` and `"busy" | "idle" | "queue"` events on `ActorRef`, `Vm`, and `Wasm`, bounded FIFO backpressure (`POOL_EXHAUSTED`), hung/crashed slot auto-replacement with rapid-boot crash-loop protection, and automatic load-balancing when local/remote `send` targets a named pooled actor.
  - Upgraded `zod` to `^4.6.7`, pinned transitive `ws` to `>=8.23.1`, updated `tsdown` (`^0.23.9`) and `@types/bun` (`^1.4.5`) -> `bun audit` 0 vulnerabilities.
  - Credited `@GaspardKirira` via cherry-picked PR #5 CI commit (`82d73a6`) + `CHANGELOG.md` and `README.md` Contributors section.
- Performance, Tier 2 zero-copy & security refinements (driven by full benchmark + claim audit):
  - Extracted zero-dependency `src/future/source-utils.ts` (`isFileSource` + `hasDangerousCallbackPattern`), removing `wasm/prepare` (~31ms) and static `data-cache` imports from `worker-bootstrap.ts`. Worker spawn p50 dropped **56.3ms → 31.4ms (-44%)** and per-actor RSS dropped **4.28MB → 3.50MB (-18%)**.
  - Fixed Tier 2 `WRITE_REQUEST` double-copy bug (no longer sends `data: Uint8Array` over `postMessage` before writing to SAB) and added exact `byteLength` tracking on `Lock`, `CommitMessage`, and `BoxEntry`. Eliminates stale trailing bytes on recycled boxes and cuts 4 MB zero-copy `raw()` latency **8.3x p50 / 36x p99** (`4.36ms → 525us`, `25.5ms → 705us`) and 1→4 1 MB group share **6.0x** (`4.27ms → 708us`, **9.5x faster than Tier 1 fanOut**). `raw()` returns a true zero-copy SAB `subarray` view; `binary()` returns an exact-length detached copy safe to return out of `use()`.
  - Cached `self` and `ctx` once during `handleInit` in `worker-bootstrap.ts` and `vm-bootstrap.ts` instead of reallocating `Proxy`/`TextDecoder`/`fmt` on every message (`createVm` RTT **63us → 41us**, warm worker pool **2.3x faster**, remote Socket.IO fanOut **2,599 → 5,000 op/s**).
  - Hardened callback validator in `source-utils.ts` to block `Bun`, indirect `require`/`eval`, `Function`, and `.constructor` / `["constructor"]` escapes; fixed `docs/tasks.md` to accurately show `"task-settled"` arriving on `actor.subscribe` (and upgraded `benchmarks/harness.ts` to report `p99`).
- DX & Documentation Overhaul (slang-aligned, one-way reactive model): standardized every messaging call on `fn(msg, data?, options?)`; symmetric handle verbs across `ActorRef`, `Vm`, and `Wasm` (`receive`, `subscribe`, `stop`, plus `self.send` / `ctx.stop` / `ctx.stopTask` / `supervisor.stop` / `group.stopAll`); removed public `request`/`ctx.reply`/`RequestMessage`/`isRequestMessage`/`describeActorError` (internal data cache keeps private `__dataReply` hidden); unified root `match` across `Result`, `Option`, and `Message`; aligned errors to `slang-ts` (`FutureResult<T>` with human `.error`, `UPPER_SNAKE_CASE` `.category`, non-enumerable `.raw`); added `ctx.write` auto-encode/type-infer, scoped `use(msg, fn)` auto-release (`useSharedBox` wraps `fn(reader)` to satisfy `slang-ts` `NestedValueGuard`), typed `msg: Message` default in callbacks, and renamed `createClusterGroup` → `createCluster`. Overhauled `README.md`, added `docs/README.md` + `docs/messaging.md` (archived `request-response.md` to `trash/`), aligned all `docs/*.md` to `writing-guide.md`, fixed `docs/persistence.md` `Result` unwrap bug, and added bundled `skill/SKILL.md` (`package.json` `files: ["dist", "skill"]`).
- WASM isolates (`createWasm`) + `{ file }` source QoL: added `src/future/wasm/` (`createWasm`, `\x1e`-prefixed NDJSON stdio protocol, Zod validation, 1 MiB frame cap, JS default via `wasmer/edgejs@=0.2.5`, Python via `python/python@=3.13.20`, raw WASI/WASIX `.wasm` via `packages.load(bytes)`). Mirrors `createVm` (`id`, `runtime`, `send`, `receive`, `close`, optional `fs` when `permissions.fs` opted in). Deny-by-default permissions (`network: false`, `fs: false`, `env: {}`); host FS mounts copy into `/workspace` (copy-on-write by default; opt-in `syncOnClose: true`). `@wasmer/sdk` kept optional peer dep + external in `tsdown.config.ts` and fully hidden behind `WasmBackend`. Refcounted shared `Wasmer` client closes cleanly when last isolate closes. Added `{ file: string }` handler loading across `createWasm`, `createVm`, and `supervisor.spawn`/`group.spawn` (with pre-init message buffering during async `import()`). Learnings: Wasmer `sandbox.fs` requires paths inside `/workspace` (`normalizeGuestPath` anchors all paths automatically); EdgeJS `process.exit(0)` does not unwind the current callback turn (shim closes readline and returns immediately); Wasmer registry GraphQL cache expires after ~10m while `.bin` blobs stay cached.
- Worker-only execution: in-process execution was removed. Every supervisor actor is a `node:worker_threads` Worker, serialized, killable, and closure-free. `maxActors` is 2/4/8/16/32 per supervisor node, defaulting from CPU parallelism. VM remains the process-level option via `createVm`. Isolation is fixed at spawn.
- Toolchain: Bun 1.4.4 → 1.4.5, TypeScript 5 → 7.0.2, build moved from `bun-build.ts` + `tsc -p tsconfig.build.json` to `tsdown` 0.23.7 (`tsdown.config.ts`). Build emits `index.js`, `worker-bootstrap.js`, `vm-bootstrap.js`, chunks, and `.d.ts` into `dist`; bootstraps resolve `.ts` in source and `.js` in the package. TypeScript peer is `^5.9.3 || ^7.0.2` and optional. `bun run build` is `tsdown`; `bun run export` runs tests, typecheck, build.
- Review fixes: capability extension now debits the source budget (no use amplification); local replies must come from the request target; worker protocol handlers are typed and dispatched through `safeTry` (malformed/rejected frames terminate the offending actor instead of leaking); hidden data actor is internal (does not consume `maxActors`) and returns `Err`; cluster secret minimum 16 bytes and socket auth failures map to `auth_failed`; `RequestMessage`/`isRequestMessage` + `describeActorError` added; `ctx.reply` returns boolean; public factories have JSDoc examples; docs-verify covers phases 4–10; vitest removed and `.backup`/`.commandcode` ignored.
- Phase 10 (additions doc): opt-in persistence. `createStore({ path })` wraps `bun:sqlite` (WAL, JSON values, key prefix queries). `SupervisorConfig.store` enables `ctx.state.get/set/delete/keys`, namespaced by actor address — named actors recover across restarts/new supervisors; unnamed don't. Worker state ops use `STATE_OP`/`STATE_RESULT`. Store is user-owned; JSON only; `store_unavailable` when absent.
- Phase 9 (additions doc): `createScheduler()` with `every`/`at`/`cron(expr, handler, { timezone })`. Cron delegates to `node-cron` (timezone option, no-overlap); handler errors swallowed; cancel/stop; tasks unref'd.
- Phase 8 (additions doc): cluster data refs. `supervisor.data` / `ctx.data` (`put/get/delete`) back a bounded TTL JSON cache per node (`ClusterPolicies.dataCache`), served by a hidden worker data actor over request/reply. `DataRef { cluster, node, actor, key }` is passed in messages and resolved locally or remotely. Cluster required; refs are bearer tokens; `data_not_found`; no Tier 2 across the wire.
- Phase 7 (additions doc): capabilities. `createCapability` + `ActorConfig.capabilities`; opt-in `capabilities.enforce` resource checks; `ctx.capabilities.share/transfer/extend` with monotonic derivation (resource/methods/expiry/uses shrink; transfer/share only disabled); maxUses consumed per call; holdings dropped on terminate. Capabilities are supervisor-local (`cluster_mismatch` across supervisors); cluster auth stays node-level HMAC. Worker ops use `CAPABILITY_OP`/`CAPABILITY_RESULT`.
- Phase 6 (additions doc): distributed fan-out + originator-side reduction. `supervisor.fanOut` / `ctx.fanOut(targets, msg, { data | dataFor, timeoutMs, concurrency, reduce })` → `FanOutReport` (input-ordered entries, counts, optional `reduced`/`reduceError`). One `request` per target so cluster/auth/timeout rules apply; target failures are captured per entry and the call never rejects. Shared `runFanOut` helper (main-thread and worker; workers run it in-worker). No discovery, retries, or code mobility.
- Phase 5 (additions doc): request/response over messaging. `ctx.request`/`supervisor.request` return the reply `Message`; request messages carry an internal `id` and `ctx.reply(m, data)` uses it. Worker actors use supervisor pending maps + `REQUEST`/`REQUEST_RESULT`/`REPLY` protocol; remote uses `kind: "request"` envelopes answered by Socket.IO ack or HTTP 200 body, with the reply envelope HMAC-validated against request id + target. `request_timeout` added (5s caller default, 30s receiver clamp). At-most-once: no retries/offline queue. Pending requests fail on terminate/shutdown.
- Phase 4 (additions doc): cluster groups + remote transport. `createClusterGroup` binds a transport (`socket.io` via socket.io/socket.io-client, or `http` via Bun.serve), HMAC auth, and policies; declare it on a supervisor, group, or actor (actor → group → supervisor). One strict zod `RemoteEnvelope` for both transports, canonical JSON + HMAC-SHA256, ±30s timestamp, bounded replay cache, allowlist, token-bucket rate limit, 1 MiB frame cap. Same-node sends stay node-local; remote sends go through the cluster; unclustered actors are node-local; cross-cluster → `cluster_mismatch`. Socket.IO inbound connections double as reply routes. Worker SEND_TO and children carry cluster binding. Tier 2 stays local; no cross-node DOWN/retries/request yet. Docs: README Clusters & Remote, `docs/transport.md`, spec §5.
- DX pass on Phase 3: `self.emit` renamed from `self.send` (broadcast vs directed is unambiguous; `VmSelf` too); `ActorSendResult` typed codes over slang `Result` (`error` = code, `raw` = `{ code, message }`); `link`/`monitor`/`terminateActor` accept a ref or address; `createSupervisor()` works with no config (defaults 8×1mb pool; actor cap now 2/4/8/16/32); diagnostics tests moved to `bun:test`.
- Phase 3 (additions doc): actor addressing — `ActorAddress { node, actor }` routable identity; `ActorId` remains the instance id. `config.name` is the stable/lookup address component (unique per supervisor, survives supervised restart); unnamed actors use the instance id. `Message.from`, `InboxEntry.from` and DOWN payloads carry addresses (DOWN = `{ address, reason }`, envelope from `__system__`). New `ctx.send` / `supervisor.send` → `ActorSendResult` routed through worker `MSG`; workers use a `SEND_TO`/`SEND_RESULT` protocol pair with timeout. Foreign nodes return `Err("foreign_node")` until Phase 4. New `ActorRef.address`, `self.address`, `supervisor.node`; `ActorConfig.name` uniqueness enforced. Same-node routing only at that point; directed Tier 2 was a later phase.
- slang-ts 0.0.8 → 0.2.3 (latest): `superPromise`/`Executor`/`SuperPromiseOptions` API unchanged for Phase 2 use. Breaking typings: `safeTry` gained `NestedValueGuard`/`AsyncCallbackGuard` rest-parameter guards that reject generic return types — `pubsub.request` now types its promise as the non-generic `WorkerToMainMessage` and casts back to `T`. Runtime changes: `match` non-exhaustive message uses `:` not `—`; non-Error throws serialize via JSON (`Err('{"custom":"object"}')`); `{ throw: true }` re-throws sync errors synchronously. Fixed restored Phase 2 code calling `.then` on a sync `safeTry` Result (local task notify) and worker handlers now `await safeTry`.
- Phase 2 (additions doc): actor-owned SuperPromises — `ctx.task(name, executor, opts?)` registers/starts/returns; duplicate replaces (aborts previous); settle auto-sends plain `task-settled { name, ok, value?, error? }` to self (Result instances wouldn't survive worker clone); `ctx.abortTask(name)` → boolean; failure arrives as message, actor lives; terminate aborts owned (worker tasks die with worker). slang timeout/retry pass through; aborts cooperative (verified in slang source: timeout fires signal, ignorant executors hang).
- Phase 1 (superseded): in-process actor execution existed briefly and was later removed. Worker threads are the only supervisor actor placement. The in-process path, its FIFO pump, and its supervisor-side task map are gone. Every actor is serialized, killable, and closure-free.
- Found empirically: Bun inlines `const` primitives into serialized fn source (`let`/objects/functions stay free) — isolation tests must use `let`; docs note the quirk.
- Added `match(msg, handlers)` message-dispatch helper (`src/future/match-msg.ts`): wraps slang's `matchAll`, full message to handlers, `_` required + must explicitly handle unknown mail (workers reply `self.emit("error", ...)`, main thread logs). Exposed as import, `ctx.match` (ActorContext + VmContext), and bare global in worker/vm callbacks. Root barrel `match` is ours; slang's Result `match` still from `"slang-ts"` directly (`tests/match.spec.ts` re-pointed).
- slang-ts 0.0.7 → 0.0.8: `matchAll` still primitives-only (verified dist source + official docs — objects/ arrays/functions throw); `println` now single `console.log` of space-joined args + `\n` (3 tests updated); `setEnvironment` added.
- Bun 1.3.9 → 1.4.2: resourceLimits still unenforced (test passes); no worker behavior changes observed.
- Docs reverted from if/else to `match()` (README, architecture, supervision, spec); spec Result-dispatch snippets use slang's `match` (main thread) or isOk unwrap (workers).
- Docs-verification pass: every README/docs snippet now tested against real implementation (`tests/docs-verify.spec.ts`, 15 tests). Fixed docs: README (Isolation Model honesty, Benchmarks section, featured example inline+if/switch, createVm example inline, Message Dispatch section), architecture.md (removed matchAll-on-objects claims), supervision.md (child example if/switch), shared-memory.md (removed false `codecs` claim), spec.md (implementation-drift note on matchAll + 3 snippets). context.md matchAll claim corrected (primitives only).
- Fixed child receive bug: `createChildActorRef.receive` was throwCtx; now real — CHILD_MESSAGE worker→main + MSG main→worker + pre-INIT queue in worker-bootstrap (init race). Supervision doc matches reality.
- Fixed worker boxSize NaN bug: worker did `Number("1mb")` = NaN → SAB offsets NaN → empty writes → `JSON Parse error: Unexpected EOF`. Supervisor INIT now sends resolved numeric `memoryPool.boxSize`.
- Fixed root `index.ts` missing `createVm` export (named list → `export * from "./src/future"`).
- Benchmark suite added (`bun run bench`): tier1 100 signals ~1.76ms, tier2 ~310-360µs flat, spawn+first signal ~48ms, pool ~5.25ms, raw worker ~60µs (3× averaged, noisy 4GB box).
- vm.spec.ts close test de-flaked: fixed 100ms wait → promise with 5s bound (was flaky under load).
- Added createVm crash detection: onExit handler marks vm closed when subprocess dies unexpectedly (native crash, unhandled rejection); previously send()/close() threw ERR_IPC_CHANNEL_CLOSED after death
- Added createVm tests: hung subprocess cannot block main/other vms, crash detection, ctx.terminate clean close, callback runtime error path
- Added createVm: isolated OS subprocess for untrusted code (send/receive/close, no actors/supervision, JSON IPC via Bun.spawn)
- Added worker resourceLimits plumbing (Node parity; unenforced on Bun 1.3.9 — see Known Limitations)
- Fixed owner-share refCount leak: `readers.delete(actorId)` in handleCommit excludes writer from readers set
- Fixed resource proxy args bug: `args` → `args[0]` in worker-bootstrap.ts RESOURCE_REQUEST
- Fixed misleading fmt.alloc JSDoc: "SAB-backed" → "heap buffers (copied into SAB on write)"
- Added integration tests: explicit heartbeat, implicit heartbeat, ctx.resources, ctx.spawn, callback validation, linked authorization, per-actor timeouts, resource cleanup on shutdown
- Added README sections: Termination Guarantees, Child Actor Operations (ctx.spawn/link/monitor), Diagnostics Configuration Reference
- Added Teamwork Philosophy and Delegation Protocol to AGENTS.md

## Boundaries (DO NOT CROSS)
- `/backend`, `/nile`, `frontend/api` — never touch
- DB commands — ask user first
- Git commands — ask user first
- `.env` — never read/edit
- Servers — never start
