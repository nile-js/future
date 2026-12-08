# Changelog

All notable changes to `@nilejs/future` are documented in this file.

## 1.1.0 - 2026-12-08

Adds full Node.js 22.5+ and 24+ runtime support alongside Bun 1.4.5+, standalone `createActor`, unified `createIsolate`, and the self-healing `pool` option across actors and isolates.

### Node.js and Bun dual-runtime support

- **SQLite persistence on Node.js (`createStore`):** loads `bun:sqlite` on Bun and built-in `node:sqlite` (`DatabaseSync`) on Node.js 22.5+, without native build steps.
- **OS process isolates on Node.js (`createIsolate` / `createVm`):** spawns child processes via `Bun.spawn` on Bun and `node:child_process` `fork()` on Node.js, filtering eval flags from `process.execArgv` so inline scripts and test runners boot cleanly.
- **HTTP and Socket clusters on Node.js:** `"http"` cluster transport runs on standard `node:http` in both runtimes, with clean connection draining on `close()` and `supervisor.shutdown()`.
- **Node.js compatibility test suite (`test:node`):** added `tests/node-compat.mjs` verifying actors, pools, isolates, Tier 2 shared memory, `node:sqlite` persistence, resources/capabilities, HTTP and socket clusters, scheduler, and `@nilejs/future/fp` on Node.js 24, wired into GitHub Actions CI alongside Bun.

### Standalone actors, unified isolates, and `pool`

- **Standalone actors (`createActor`):** run an isolated actor directly with `createActor(source, options?)` without creating a supervisor manually. Reach for `createSupervisor` when you need supervision groups, shared resources, persistence, or cluster routing.
- **Unified isolates (`createIsolate`):** single entry point `createIsolate(source, { type: "wasm" | "vm", ... })` (defaults to `"wasm"`). `createWasm` and `createVm` remain exported for direct use.
- **Persistent sidecar and warm pools (`pool` option):** pass `pool: true` (persistent sidecar of size 1), `pool: N` (warm pool of `N`), or `pool: { size, maxQueue, timeout, recycleAfter }` to `createActor`, `supervisor.spawn`, `group.spawn`, `createIsolate`, `createVm`, or `createWasm`.
- **Pool visibility and self-healing:** added `stats()` (`{ size, busy, idle, queued, maxQueue?, completed, replaced }`) and `"busy"`, `"idle"`, and `"queue"` events on `ActorRef`, `Vm`, and `Wasm`. Hung or crashed slots are stopped and replaced automatically; full queues fail fast with `POOL_EXHAUSTED`. Named pooled actors on a supervisor automatically load-balance local and remote `send(..., { to })` traffic.
- **Universal sources and clearer errors:** inline callbacks, stringified handler source, and `{ file }` work across `createActor`, `supervisor.spawn`, `createIsolate`, and `createVm`. Unbound outer-variable `ReferenceError` messages now include an actionable hint explaining isolation and how to pass data, files, or resources.

### DX, ergonomics, and security updates

- **Target-first `send` and `fanOut`:** pass actor instances or addresses first with `supervisor.send(actorB, "topic", data, policy?)`, `ctx.send(actorB, "topic", data, policy?)`, `self.send(msg.from, "reply", data)`, and `supervisor.fanOut([a, b], "topic", data, { concurrency })`. Legacy `(msg, data, { to })` calls remain supported.
- **Zero-boilerplate clusters, stores, resources, and scheduling:**
  - `createCluster({ name, transport: "socket" | "http", listen, peers, secret })` flat shorthand (alongside nested `transport` / `auth`), and remote `{ node, actor }` addresses inherit the supervisor's bound cluster automatically when `cluster` is omitted.
  - `createStore("./future.db")` accepts a string path directly (alongside `{ path }`).
  - `resources` support plain-function method shorthands (`get: (args) => ...`) and optional Zod `input` / `output` schemas.
  - `scheduler.every("5s", fn)` accepts human duration strings (`ms`, `s`, `m`, `h`, `d`) alongside millisecond numbers.
  - Uniform `await actor.stop()` returns `Promise<void>` across all actors and isolates, and `supervisor.use(msg, fn)` reads Tier 2 shared memory boxes directly from `supervisor.on("msg", ...)`.
- **Performance (Tier 2 fast path & hot-path optimizations):** added a companion lock-free slot table (`slotSab`) collapsing uncontended Tier 2 `ctx.write()` calls from 4 thread hops to 2, zero-allocation `TextEncoder.encodeInto` directly into the shared buffer, O(1) idle lease-check bailout, cached `actorOk()`, and a sync fast path for non-async handlers. Tier 2 latency dropped 33% to 65% (`64 B` down to `80 us` p50, `1 MB` raw zero-copy down to `180 us` p50 / `5,375 ops/sec`), and Node.js v24 `4 KB` JSON dropped 49% (`108 us` p50).
- **Dependencies & security:** upgraded `zod` to `^4.6.7`, pinned transitive `ws` to `>=8.23.1`, and updated `tsdown` and `@types/bun` to clear both high-severity advisories (`bun audit`: 0 vulnerabilities).

### Contributors

- Thanks to `@GaspardKirira` for contributing the GitHub Actions CI workflow.

## 1.0.0 - 2026-12-03

First stable release of `@nilejs/future`, a high-performance actor runtime and task primitives library for TypeScript on Bun, inspired by Erlang.

### Runtime and isolation

- **Worker actors (`createSupervisor`):** isolated worker threads with instant `stop()`, configurable `maxActors` (2, 4, 8, 16, or 32), inline callback or `{ file }` loading, and hardened callback validation.
- **WebAssembly sandboxes (`createWasm`):** locked-down JS (default), Python, and compiled `.wasm` isolates with deny-by-default permissions (`network`, `fs`, `env`), copy-on-write host mounts (`syncOnClose` opt-in), and `{ file }` loading.
- **OS subprocess VMs (`createVm`):** isolated child processes with inline callback or `{ file }` loading for strict OS memory ceilings.

### Messaging and delivery policies

- **Actor-centric verbs:** `receive(msg, data?, policy?)` delivers messages within, `send(msg, data?, options?)` sends messages out to others, and `on("msg" | "start" | "exit" | "error", fn)` reacts to lifecycle and message events across `ActorRef`, `Vm`, `Wasm`, and `Supervisor`.
- **Delivery policies (`SendPolicy`):** `{ timeout, retry, delay, defer }` inspired by `slang-ts`'s `superPromise`, eliminating manual `setTimeout` timers and automatically stopping hung local actors, VMs, or WASM isolates on timeout.
- **Two-tier messaging:** Tier 1 structured messages with `msg.from` addressing plus Tier 2 zero-copy shared memory (`ctx.write` with automatic encoding and scoped `use()` auto-release).
- **Unified `match`:** dispatches on `Message`, `Result`, and `Option` from one function, with `@nilejs/future/fp` subpath re-exporting `slang-ts` utilities (`Ok`, `Err`, `option`, `safeTry`, `matchAll`, `superPromise`, `superRunner`, `createSignal`).

### Supervision, clusters, and state

- **Supervision trees:** `createGroup({ strategy, retry })` with `one-for-one`, `one-for-all`, and `rest-for-one` restart strategies, backoff policies, `link`, `monitor`, and `DOWN` notifications.
- **Clusters and fan-out:** `createCluster` over `"socket"` or `"http"` transports with signed frames, rate limiting, actor allowlists, `fanOut` bounded-concurrency dispatch, and cluster `data` references.
- **Resources and capabilities:** boundary-validated main-thread `resources` with automatic internal `release()` cleanup on `supervisor.shutdown()`, plus monotonic `createCapability` badges (`share`, `transfer`, `extend`).
- **Tasks, scheduling, persistence, and diagnostics:** `ctx.task` / `ctx.stopTask`, `createScheduler` (`every`, `at`, `cron`), `createStore` (`bun:sqlite` backing `ctx.state`), and zero-cost opt-in diagnostics.
- **Agent skill:** ships `skill/SKILL.md` in the published package alongside full module guides in `docs/`.
