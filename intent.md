# Intent: Phase 1 — local actor mode (default)

## Agreed design (user-approved)
- Terminology: **mode**, not placement. `ActorConfig.mode?: "local" | "worker"`, default `"local"`.
- `mode: "remote"` throws "not implemented" (Phase 4).
- Async inbox pump (queueMicrotask FIFO) — send-returns-before-delivery parity with workers.
- Full ctx for local actors (same SAB, direct calls, no IPC hop).

## Implementation
1. `types.ts`: `ActorMode`; `ActorConfig.mode`; `InternalActorState.worker?` optional + `local?` runtime slot `{ callback, self, ctx, enqueueInbox }`.
2. New `src/future/fmt-utils.ts`: move `createFormatUtils` verbatim from worker-bootstrap; both import it.
3. `supervisor.ts`:
   - `spawnActor` branches on mode (remote/unknown → throw).
   - `spawnLocalActor`: id, state, local self/ctx, FIFO pump, `createActorRef` with main-thread impls, diagnostics.
   - Extract box-claim from `handleWriteRequest` for reuse by local `ctx.write` (fast path) + queued path via existing `writeQueue`/`serveWriteQueue` (resolve does copy+commit).
   - Local `ctx.read`: share box-reader logic with `readFromBox` (extract helper).
   - Local `ctx.resources`: direct `resourceManager.execute` (mirror worker proxy shape + timeout).
   - `handleCommit` INBOX loop: `readerChannel ? send : state.local?.deliverInbox(message)`.
   - Callback errors → `handleError` → `terminateActor` (mirrors worker ERROR path).
   - `terminateActor`: guard worker/channel teardown.
4. `tests/future/modes.spec.ts`: default-is-local, closures, full API, link/monitor/DOWN, terminate, restart keeps closures, local Tier-2, remote throws, worker opt-in still isolated.
5. Migrate suite/benchmarks: add `{ mode: "worker" }` where isolation/serialization is the point.
6. Docs mode-aware: README Modes section + Context table note; spec serialization statements scoped to worker/remote; context.md.

## Blast radius
- Default flip: all bare `spawn()` calls become local. Mechanical migration; closure-free callbacks pass under either mode.
- `InternalActorState.worker` optional: ripples to terminate + diagnostics builders (checked at implementation).
- No change to worker path logic (extract-only refactors), group-manager untouched (mode rides in stored config).
