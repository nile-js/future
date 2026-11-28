# Task: Phases 7–10 — capabilities, data refs, scheduler, persistence

## Phase 7 — Capabilities
- [x] `createCapability` + `Capability`/`CapabilityConstraints`/`CapabilityNamespace`
- [x] `ActorConfig.capabilities` grants; opt-in `SupervisorConfig.capabilities.enforce`
- [x] Resource enforcement (local proxy + worker `RESOURCE_REQUEST`) with maxUses/expiry
- [x] `ctx.capabilities.share/transfer/extend`; monotonic extension; supervisor-local targets
- [x] Worker `CAPABILITY_OP`/`CAPABILITY_RESULT`; holdings dropped on terminate
- [x] Tests `capabilities.spec.ts` (9)

## Phase 8 — Distributed data
- [x] `DataRef` + `supervisor.data` / `ctx.data` (`put/get/delete`)
- [x] Bounded TTL JSON cache (`ClusterPolicies.dataCache`) in `data-cache.ts`
- [x] Hidden local data actor served via request/reply; remote refs over the cluster
- [x] Worker `ctx.data` via `requestViaSupervisor` + `dataActor` in INIT
- [x] Tests `data.spec.ts` (7)

## Phase 9 — Scheduler
- [x] `createScheduler` with `every` / `at` / `cron(expr, handler, { timezone })`
- [x] `node-cron` schedules (validation, timezone, no-overlap)
- [x] cancel/stop/size, handler-error isolation, unref'd timers
- [x] Tests `scheduler.spec.ts` (8)

## Phase 10 — Persistence
- [x] `createStore({ path })` on `bun:sqlite` (WAL, JSON values, prefix keys)
- [x] `SupervisorConfig.store` + `ctx.state.get/set/delete/keys` namespaced by address
- [x] Worker `STATE_OP`/`STATE_RESULT`; recovery for named actors
- [x] Tests `persistence.spec.ts` (7)

## Verification
- typecheck clean, **523/523 tests** across 29 files, build clean.
- Docs: README sections, spec §5 additions, context.md.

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
