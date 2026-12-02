# Task: Phases 7–10 — capabilities, data refs, scheduler, persistence

## Phase 7 — Capabilities
- [x] `createCapability` + `Capability`/`CapabilityConstraints`/`CapabilityNamespace`
- [x] `ActorConfig.capabilities` grants; opt-in `SupervisorConfig.capabilities.enforce`
- [x] Resource enforcement (local proxy + worker `RESOURCE_REQUEST`) with maxUses/expiry
- [x] `ctx.capabilities.share/transfer/extend`; monotonic extension; supervisor-local targets
- [x] Worker `CAPABILITY_OP`/`CAPABILITY_RESULT`; holdings dropped on terminate
- [x] Tests `capabilities.spec.ts` (10, incl. no use amplification)

## Phase 8 — Distributed data
- [x] `DataRef` + `supervisor.data` / `ctx.data` (`put/get/delete`)
- [x] Bounded TTL JSON cache (`ClusterPolicies.dataCache`) in `data-cache.ts`
- [x] Hidden local data actor served via request/reply; remote refs over the cluster
- [x] Worker `ctx.data` via `requestViaSupervisor` + `dataActor` in INIT
- [x] Tests `data.spec.ts` (8, incl. internal actor budget)

## Phase 9 — Scheduler
- [x] `createScheduler` with `every` / `at` / `cron(expr, handler, { timezone })`
- [x] `node-cron` schedules (validation, timezone, no-overlap)
- [x] cancel/stop/size, handler-error isolation, unref'd timers
- [x] Tests `scheduler.spec.ts` (6, node-cron)

## Phase 10 — Persistence
- [x] `createStore({ path })` on `bun:sqlite` (WAL, JSON values, prefix keys)
- [x] `SupervisorConfig.store` + `ctx.state.get/set/delete/keys` namespaced by address
- [x] Worker `STATE_OP`/`STATE_RESULT`; recovery for named actors
- [x] Tests `persistence.spec.ts` (7)

## Review fixes (AGENTS.md pass)
- [x] Capability extension debits source `maxUses` (no amplification)
- [x] Local replies only resolve from the request target; `ctx.reply` returns boolean
- [x] Worker protocol handlers typed (no `as any`) and dispatched through `safeTry`
- [x] Hidden data actor is internal (no `maxActors` cost) and failure-safe
- [x] Cluster secret minimum 16 bytes; socket auth failures map to `auth_failed`
- [x] `RequestMessage`/`isRequestMessage`, `describeActorError`
- [x] JSDoc examples on public factories
- [x] docs-verify covers phases 4–10; stale docs corrected
- [x] vitest removed; all tests on `bun:test`; `.backup`/`.commandcode` ignored

## Execution Model
- [x] Worker thread is the only supervisor actor placement; in-process runtime removed
- [x] Every actor body serialized; outer scope unavailable
- [x] Isolation fixed at spawn; stricter isolates are new declarations
- [x] VM remains the process-level option via `createVm`
- [x] Actor cap is 2/4/8/16/32 per supervisor node, defaulted from CPU parallelism
- [x] Hidden data actor runs in a worker and stays outside the cap

## Toolchain
- [x] Bun 1.4.4 → 1.4.5
- [x] TypeScript 7.0.2 (`types: ["bun"]` in tsconfig)
- [x] tsdown 0.23.7 replaces `bun-build.ts` + `tsconfig.build.json`
- [x] Build entries: `index`, `worker-bootstrap`, `vm-bootstrap`; `.js` + `.d.ts` output
- [x] Bootstrap paths resolve source `.ts` and built `.js`
- [x] Peer TypeScript `^5.9.3 || ^7.0.2` (optional)

## WASM Isolates & File Sources (`{ file }`)
- [x] Phase 0 Bun 1.4.5 spike verifying `@wasmer/sdk@0.19.1` (EdgeJS, Python 3.13.20, raw WASI binary, piped stdio, `kill()`, clean exit)
- [x] `src/future/wasm/` (`protocol.ts`, `fs-sync.ts`, `backend.ts`, `prepare.ts`, `js-guest.ts`, `python-guest.ts`, `index.ts`)
- [x] `createWasm` exported with `createVm`-aligned handle (`id`, `runtime`, `send`, `receive`, `close`, optional `fs`)
- [x] Deny-by-default `permissions` (`network: false`, `fs: false`, `env: {}`), copy-on-write host mounts + opt-in `syncOnClose`
- [x] `@wasmer/sdk` optional peer dependency + `tsdown` external; hidden behind `WasmBackend`
- [x] `{ file: string }` source loading across `createWasm`, `createVm`, `supervisor.spawn`, and `group.spawn`
- [x] Tests (`wasm-protocol.spec.ts`, `wasm.spec.ts`, `file-source.spec.ts`, `docs-verify.spec.ts`)
- [x] Docs (`docs/wasm.md`, `docs/architecture.md`, `README.md`, `spec.md`, `context.md`, `intent.md`)

## DX & Documentation Overhaul
- [x] Universal `fn(msg, data?, options?)` across `receive`, `self.send`, `ctx.send`, `supervisor.send`, `fanOut`, `ctx.write`
- [x] One-way reactive model: removed public `request` / `ctx.reply` / `RequestMessage` / `isRequestMessage` / `describeActorError` (internal data cache round-trip preserved privately)
- [x] Symmetric handle verbs across `ActorRef`, `Vm`, and `Wasm`: `receive`, `subscribe`, `stop` (`supervisor.stop`, `group.stopAll`, `ctx.stop`, `ctx.stopTask`)
- [x] Unified `match(value, handlers)` handling `Result`, `Option`, and `Message` without colliding with `slang-ts`
- [x] Slang-aligned `FutureResult<T>` & `FutureErrorCategory` (human `.error`, UPPER_SNAKE `.category`, non-enumerable `.raw`)
- [x] Ergonomics: typed `msg: Message` default in callbacks, `ctx.write` auto-encode/type-infer, `ctx.use` / `actor.use` / `group.use` auto-release, `createCluster` rename
- [x] Full test suite + benchmarks migrated + new `dx-ergonomics.spec.ts`
- [x] Docs overhaul (`README.md`, `docs/README.md`, `docs/messaging.md` replacing `request-response.md`, all `docs/*.md` updated to `writing-guide.md`)
- [x] Bundled agent skill `skill/SKILL.md` shipped via `package.json` `files: ["dist", "skill"]`

## Verification
- typecheck clean, **546/546 tests** across 33 files, build clean.
- Docs: README sections and deep links, spec §5 additions, context.md, docs-verify phases 4–10, and new `docs/` pages for addressing, request/reply, fan-out, tasks, capabilities, data, scheduling, and persistence.
- README rewritten for approachability: one actor, feature table, isolation levels, Tier 1/Tier 2, remote actors, supervision, resources/capabilities, API summary, constraints, deep links.

## Design notes
- Capabilities are supervisor-local authority; remote envelope auth remains node-level
  HMAC. Capabilities do not cross transports yet.
- Data refs are bearer tokens (unguessable keys), JSON-only, no Tier 2.
- Scheduler is separate from actors; cron is delegated to `node-cron`.
- Persistence is opt-in and user-owned; state keys are address-scoped, so named
  actors recover and unnamed actors do not. No event sourcing/replay.

## Deferred / known gaps
- Cross-node capability delegation and per-actor envelope authority.
- Large/streamed remote data (chunking) beyond JSON refs.
- Cross-node link/monitor/DOWN.
- Scheduler durability (jobs are in-memory) and cluster-wide scheduling.
