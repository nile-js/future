# Intent: Phase 2 — actor-owned SuperPromises (ctx.task / ctx.abortTask)

## Agreed design (user-approved)
- `ctx.task(name, executor, options?)` → registers + auto-subscribes (starts lazy
  executor) + returns SuperPromise for direct await. Duplicate name replaces
  (aborts previous). `ctx.abortTask(name)` → boolean.
- Settle auto-sends `self.send("task-settled", { name, ok, value?, error? })`
  plain envelope (Result instances wouldn't survive worker postMessage clone).
- Failure arrives as a message; actor lives (§3 structural, no special-casing).
- Worker tasks live in-worker (die with worker; TERMINATE aborts); local tasks
  live supervisor-side, aborted in terminateActor beside box/resource cleanup.

## Implementation
1. `types.ts`: `TaskSettled` envelope; `ActorContext.task/abortTask` (slang
   `Executor`, `SuperPromise`, `SuperPromiseOptions` type imports — no duplication);
   `InternalActorState.ownedTasks: Map<string, SuperPromise<unknown>>` (empty for workers).
2. `worker-bootstrap.ts`: module `ownedTasks` map; ctx.task (replace, attach
   settle-send via safeTry — uncloneable results yield error envelope, never a
   crash); ctx.abortTask; handleTerminate aborts all + clears.
3. `supervisor.ts`: local ctx.task/abortTask mirror (settle via handleSend);
   terminateActor aborts owned + clears.
4. `tests/future/tasks.spec.ts`: local + worker settle/abort/replace/failure≠death/
   terminate-abort (~8 tests).
5. Docs: README Tasks section, spec §5 ctx lines, context.md.

## Non-goals
VmContext (VMs aren't actors), superRunner helpers (use slang directly),
task persistence, max-tasks cap.
