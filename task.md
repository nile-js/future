# Task: Phase 2 — actor-owned SuperPromises (ctx.task / ctx.abortTask)

- [x] Restore Phase 2 work from `.backup/phase2-tasks` (`task-notify.ts`, `tasks.spec.ts`, types/supervisor/worker-bootstrap/index, docs)
- [x] slang-ts 0.0.8 → 0.2.3 (`bun add slang-ts@latest`)
- [x] Fix `.then` on sync `safeTry` Result (task-notify); await safeTry in worker handlers
- [x] Fix 0.2.3 `safeTry` guard typings (pubsub.request generic)
- [x] Update slang re-export tests (match punctuation, non-Error JSON, sync throw)
- [x] typecheck + full suite green (438/438, 21 files)
- [x] context.md updated

## Design (approved, see intent.md)
- `ctx.task(name, executor, options?)` → registers + auto-subscribes (starts lazy executor) + returns SuperPromise for direct await. Duplicate name replaces (aborts previous).
- `ctx.abortTask(name)` → boolean.
- Settle auto-sends `self.send("task-settled", { name, ok, value?, error? })` plain envelope (Result instances don't survive worker postMessage cloning).
- Failure arrives as a message; actor lives (§3 structural, no special-casing).
- Worker tasks live in-worker (die with worker; TERMINATE aborts); local tasks live supervisor-side, aborted in terminateActor beside box/resource cleanup.

## Learnings
- slang 0.2.3 `safeTry` overloads use `NestedValueGuard`/`AsyncCallbackGuard` rest params; generic `T` return fails to satisfy them. Annotate the callback's return as a concrete type, then cast back.
- `safeTry(() => syncVoid())` returns a `Result`, NOT a Promise — `.then` is a type error and a runtime bug. Check `.isErr` directly.
- 0.2.3 runtime changes verified: `match` non-exhaustive message uses `:` not `—`; non-Error throws serialize via JSON; `{ throw: true }` re-throws sync errors synchronously.
- Worker INBOX handling can `await safeTry` in an async handler without changing delivery semantics (supervisor still gates inbox delivery).
