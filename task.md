# Task: Phase 6 — distributed fan-out & originator-side reduction

- [x] `FanOutOptions` / `FanOutEntry` / `FanOutReport` + `fanOut` on Supervisor and ActorContext
- [x] Shared `runFanOut` helper: bounded concurrency, input-ordered results, no rejection on target failure
- [x] `data` shared payload and `dataFor(target, index)` builder (both originator-side)
- [x] Originator reduction over successful replies in input order; reducer errors captured
- [x] Main, local ctx, and worker ctx implementations (worker loop runs in-worker)
- [x] Per-target typed errors; cross-cluster/timeout/auth rules inherited from `request`
- [x] Tests `tests/future/fan-out.spec.ts` (11)
- [x] Docs: README Fan-out, spec §5, context.md
- [x] typecheck + 492/492 tests green, build clean

## Design
- One request per target; report is input-ordered `{ index, ok, reply?, error? }`.
- `fanOut` never rejects for target failures; invalid concurrency throws.
- `reduce` runs only when `fulfilled > 0`; exceptions land in `reduceError`.
- `concurrency` defaults to target count.
- No target discovery/selection, retries, or code mobility (capabilities Phase 7).

## Follow-up (deferred)
- Capability-based target selection (Phase 7).
- Large/streamed remote results (Phase 8) instead of JSON copies.
- Cross-node supervision remains unbuilt.
