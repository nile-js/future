# Intent: Phase 6 — distributed fan-out & originator-side reduction

Status: **implemented** (originator dispatch + reduction; main/local/worker). See task.md.

## Goal
Run one task across N actor handles (local, worker, or remote), collect a
per-target outcome, and optionally reduce the successful replies **at the
originator**. Built on `request()`; no new actor primitive, protocol, or
scheduler.

## API (same shape for supervisor and ctx)
```typescript
const report = await supervisor.fanOut(workers, "work", {
  dataFor: (_target, index) => ({ shard: index }),   // or a shared `data` value
  timeoutMs: 5000,
  concurrency: 4,
  reduce: (replies) => replies.reduce((sum, r) => sum + (r.data as { n: number }).n, 0),
});

report.results   // per-target: { index, ok, reply?, error? } — input order
report.fulfilled // successes
report.failed    // failures
report.reduced   // reducer output (absent when nothing succeeded)
report.reduceError // captured if the reducer throws
```

- `fanOut<R>(targets: readonly (ActorRef | ActorAddress)[], msg, options?)`
  returns `Promise<FanOutReport<R>>`; it never rejects for target failures.
  Each entry carries the typed `ActorError`.
- `data` is originator-side (not serialized to peers); `dataFor(target, index)`
  builds per-target payloads.
- `concurrency` defaults to `targets.length`; must be a positive integer.
- `reduce` receives only successful replies, in **input order**, and only runs
  when `fulfilled > 0`. Errors are captured in `reduceError`, not thrown.
- Addresses stay internal: the report identifies entries by `index`; the caller
  already owns the targets array.

## Semantics
- One `request()` per target, so every existing rule applies: cross-cluster →
  `cluster_mismatch`, remote timeout → `request_timeout`, auth → `auth_failed`.
- Fan-out is at-most-once per target; no automatic retries or resend of partial
  failures.
- Results are JSON for remote targets; Tier 2 is still local-only.
- No target discovery/capability matching: the caller supplies the targets
  (capabilities are Phase 7). No actor cloning or code mobility.
- Worker callers run the same algorithm in the worker using `ctx.request`;
  no new worker protocol.

## Implementation
1. `types.ts` — `FanOutOptions`, `FanOutEntry`, `FanOutReport`, `fanOut` on
   `Supervisor` and `ActorContext`.
2. New `src/future/fan-out.ts` — `runFanOut` with bounded concurrency, ordered
   result collection, and reduce capture (shared by main/local/worker).
3. `supervisor.ts` — `fanOut` for the main thread and local ctx (per-target
   `routeRequest`; main-thread sender adopts the target cluster).
4. `worker-bootstrap.ts` — extract `requestViaSupervisor`, add `ctx.fanOut`.
5. `index.ts` — export the fan-out types.
6. Tests `tests/future/fan-out.spec.ts`.
7. Docs — README Fan-out, spec §5, context.md.

## Test plan (~10)
1. Local fan-out: order, per-index data, report counts.
2. Mixed success/failure entries with codes; no throw.
3. Reducer receives successes in input order; `reduceError` on throw.
4. Concurrency limit respected (max in-flight counter).
5. Worker caller → local targets.
6. Socket.IO fan-out across two actors on a peer node.
7. HTTP fan-out.
8. Cross-cluster entries → `cluster_mismatch` without failing the report.
9. Empty targets and all-failed reports.
10. Same handler code works locally and remotely.

## Non-goals
- Capability-based target selection, discovery, load balancing, or scheduling.
- Retries, partial resend, streaming results, or Tier 2/large data (Phase 8).
- Workload-specific reduction inside the actor primitive.
