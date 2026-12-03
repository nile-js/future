# Changelog

All notable changes to `@nilejs/future` are documented in this file.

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
