# Task: match() helper + slang 0.0.8 upgrade fallout

- [x] slang-ts 0.0.7 → 0.0.8 (`bun add slang-ts@latest`)
- [x] Verify matchAll semantics (primitives-only, throws on objects — dist source + Context7 docs)
- [x] Fix println tests (0.0.8: joined args + `\n`, single call)
- [ ] Implement `src/future/match-msg.ts` + types + `ctx.match` + bootstrap globals
- [ ] Revert docs + docs-verify from if/else to `match()`
- [ ] typecheck + full suite green, backup, context.md, report

Learnings so far:
- slang 0.0.8 `matchAll` byte-identical dispatch logic to 0.0.7 (valueOf → primitive check → throw).
- `println` 0.0.8: single `console.log` of space-joined args + `\n`; `setEnvironment` added (default logs).
- Bun 1.4.2: resourceLimits still unenforced (existing test passes); `Bun.spawn.onExit` behavior unchanged.
- Worker callback validator bans `globalThis` literal → inject helpers as bare globals via `Object.assign`.
- Worker ERROR at INIT is diagnostics-only (subscribers see nothing) — silent timeouts mean validation/init death.
- Phase 1: Bun INLINES `const` primitives into fn.toString() (`let`/objects/functions stay free) — isolation tests must use `let`.
- Phase 1: local `Atomics.wait`/blocking callbacks freeze the main thread — blocking tests must stay worker mode.
- Phase 1: same-tick subscriber attach races are deterministic under local pump — collect multi-signal flows in one subscriber.
- Phase 1: children inherit spawner mode (worker→worker required by CHILD_MESSAGE routing; local→local explicit).
- `process.exit(1)` in a local callback kills the test runner — suite went silent; validation tests pinned to worker.
