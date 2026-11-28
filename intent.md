# Intent: Phases 7–10 — capabilities, data refs, scheduler, persistence

Status: **implemented** (see task.md). No new actor primitive: each phase is a
facility above actors or an extension of an existing subsystem.

## Phase 7 — Capabilities
- `createCapability({ resource, methods?, expiresAt?, maxUses?, transferable?, shareable? })`.
- `ActorConfig.capabilities` grants at spawn; `SupervisorConfig.capabilities.enforce`
  opts into resource checks (default false keeps legacy behavior).
- `ctx.capabilities.share` (both holders), `transfer` (sender loses), `extend`
  (derive). Extension is monotonic: resource only `"*"`→concrete, methods/expiry/
  uses only shrink, transfer/share only disabled. `maxUses` is consumed per call.
- Authority is supervisor-local (the resource owner). Cross-supervisor targets
  return `cluster_mismatch`; remote envelopes keep node-level HMAC.
- Worker ops use `CAPABILITY_OP`/`CAPABILITY_RESULT`; holdings drop on terminate.

## Phase 8 — Distributed data
- `supervisor.data` / `ctx.data`: `put(value, { ttlMs? })` → `DataRef`,
  `get(ref)`, `delete(ref)`.
- Bounded JSON cache per node (`ClusterPolicies.dataCache`: maxEntries, ttlMs,
  maxBytes) behind a hidden local actor; refs travel in normal messages.
- Remote fetches use request/reply over the cluster; values are JSON, not Tier 2.
- Refs are bearer tokens (unguessable keys), not an authorization boundary;
  cluster required; `data_not_found`.

## Phase 9 — Scheduler
- `createScheduler()` with `every(ms)`, `at(when)`, `cron(expr, handler, { timezone })`,
  `cancel(id)`, `stop()`, `size()`.
- `cron` delegates to `node-cron` (timezone option, no-overlap); handler errors
  are swallowed so schedules continue.
- Scheduling is separate from actor identity and can trigger any Future work.

## Phase 10 — Persistence
- `createStore({ path })` on `bun:sqlite` (WAL, JSON values, prefix key listing).
- `SupervisorConfig.store` enables `ctx.state.get/set/delete/keys`, namespaced by
  actor address. Named actors recover across restarts/new supervisors; unnamed
  actors do not. Values are JSON; non-serializable → `delivery_failed`.
- Worker state ops use `STATE_OP`/`STATE_RESULT`. The store is user-owned and
  never closed by the supervisor. No event sourcing, no automatic memory
  persistence, no replay of arbitrary closures.

## Non-goals (documented)
- Per-actor envelope authority/capability delegation across nodes.
- Large/streamed remote data, cross-node supervision, scheduler durability or
  cluster-wide scheduling.
