# Intent: Library & Docs DX Overhaul (Slang-Aligned, One-Way Reactive Model)

Status: **implemented**

## Goal
Simplify and unify `@nilejs/future`'s public DX and documentation around `slang-ts`'s ergonomics and a single reactive actor model: one universal `fn(msg, data?, options?)` signature, symmetric handles across `ActorRef`/`Vm`/`Wasm`, pure reactive messaging (no separate `request`/`ctx.reply` path), `slang-ts`-style humanized `Result` errors with string `.category`, unified `match`, ergonomic Tier 2 `ctx.write` + `ctx.use`, and complete docs + bundled `skill/SKILL.md`.

## Core DX Decisions
1. **Universal `fn(msg, data?, options?)` everywhere**:
   - `actor.receive(msg, data?)` / `vm.receive(msg, data?)` / `wasm.receive(msg, data?)` → immediately returns `FutureResult<void>` acknowledging delivery/queuing.
   - `self.send(msg, data?)` → broadcasts out to subscribers (`FutureResult<void>`).
   - `ctx.send(msg, data?, { to })` / `supervisor.send(msg, data?, { to })` → directed delivery (`Promise<FutureResult<void>>`).
   - `supervisor.fanOut(msg, data?, { to, dataFor?, concurrency? })` / `ctx.fanOut(...)` → bounded-concurrency reactive dispatch returning delivery `FanOutReport` (`results`, `fulfilled`, `failed`).
   - `ctx.write(msg, data, options?)` → auto-infers `type` from `data` (`Uint8Array` → `"binary"`, `string` → `"string"`, object → `"json"`) and auto-encodes; `options?: { type?, share? }`.
2. **One reactive messaging model (no public `request` / `ctx.reply`)**:
   - Every operation returns an immediate `FutureResult` acknowledging whether the delivery succeeded or failed; actor responses travel back reactively through `ctx.send(..., { to: msg.from })` or `self.send(...)` + `subscribe(...)`.
   - Internal `supervisor.data` / `ctx.data` keeps its private cache round-trip hidden inside the runtime so distributed data refs continue working seamlessly.
3. **Symmetric handle verbs across `ActorRef`, `Vm`, `Wasm`**:
   - `receive(msg, data?)` = IN to actor/isolate
   - `subscribe(fn)` = listen to messages OUT
   - `stop()` = stop & reclaim (`supervisor.stop(target)`, `actor.stop()`, `vm.stop()`, `wasm.stop()`, `ctx.stop()`, `ctx.stopTask(name)`)
   - Inside guest/actor: `self.send(msg, data?)` = OUT
4. **Ergonomics & type safety**:
   - Unified `match(value, handlers)` works on `slang-ts` `Result`, `Option`, AND Future `Message` (no import collision).
   - `ActorCallback` / `VmCallback` / `WasmCallback` default `msg` typed as `Message` (eliminates `as` casts).
   - Scoped `ctx.use(msg, fn)` / `actor.use(msg, fn)` auto-releases Tier 2 handles in `finally`.
   - `createCluster` replaces `createClusterGroup` (avoids clash with supervision groups).
5. **Slang-aligned errors (`FutureResult<T>` & `FutureErrorCategory`)**:
   - `result.error` carries a plain-English human message.
   - `result.category` carries a stable UPPER_SNAKE_CASE string category (`UNKNOWN_ADDRESS`, `ACTOR_STOPPED`, `UNKNOWN_NODE`, `TRANSPORT_FAILED`, `AUTH_FAILED`, `CLUSTER_MISMATCH`, `RATE_LIMITED`, `SEND_TIMEOUT`, `DATA_NOT_FOUND`, `STORE_UNAVAILABLE`, `DELIVERY_FAILED`, `POOL_EXHAUSTED`, `INVALID_INPUT`, `ISOLATE_CLOSED`).
   - `result.raw` keeps diagnostic `{ category, message }` non-enumerably for logs.
6. **Docs & Agent Skill**:
   - Refresh `README.md` with `slang-ts`-style *"Choose by what you want to solve"* table and clean examples.
   - Add `docs/README.md` index; update all `docs/*.md` to `writing-guide.md` standards (replace `docs/request-response.md` with `docs/messaging.md`, fix `docs/persistence.md` `Result` bug, strip internal mechanics from `docs/shared-memory.md`).
   - Ship `skill/SKILL.md` in `package.json` `files: ["dist", "skill"]`.

## Backups
Original `src/`, `docs/`, `benchmarks/`, `package.json`, `README.md`, `spec.md`, `context.md`, `task.md`, `intent.md` backed up in `.backup/dx-overhaul/`.
