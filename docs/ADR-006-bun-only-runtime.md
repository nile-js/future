# ADR 006: Bun-Only Runtime Support

## Status
Superseded in v1.1.0 (Future now supports both Bun 1.4.5+ and Node.js 22.5+ / 24+ natively: `node:sqlite` + `bun:sqlite`, `node:child_process` `fork()` + `Bun.spawn`, `node:http` cluster transport, pre-built JS bootstraps in `dist/`, and dual Bun + Node 24 CI verification).

## Context
`@nilejs/future` runs every supervisor actor in a worker thread and uses VM processes when work needs a stronger boundary. The worker bootstrap is written in TypeScript (`src/future/worker-bootstrap.ts`) and emitted as `dist/worker-bootstrap.js` for the published package. The actor resolves the source `.ts` file in development and the built `.js` file from `dist`. The callback serialization model (`fn.toString()` → `new Function()` in worker) runs inside the bootstrap either way.

## Decision
Target **Bun exclusively** as the runtime. Drop official Node.js support.

## Consequences

### Positive
- **Native TypeScript in development**: Bun resolves `.ts` imports in worker threads without a loader. The published package ships a JavaScript bootstrap entry instead.
- **Simpler testing**: `bun test` works out of the box. No need for `tsx`, `ts-node`, or `vitest` workarounds.
- **Reduced maintenance**: One runtime to test, one set of edge cases, one set of optimizations.
- **Better DX**: Users don't need to configure loaders or pre-build worker files.

### Negative
- **Node.js ecosystem excluded**: Users on Node.js cannot use `@nilejs/future` without switching to Bun.
- **Perception risk**: Some teams may see "Bun-only" as immature or risky.

### Mitigation
- Document the Bun requirement clearly in README and installation docs.
- If demand is high, Node.js support can be added later via:
  - Pre-compiled worker bootstrap (dist/worker-bootstrap.js)
  - `tsx` loader integration
  - Separate `@nilejs/future-node` package

## Related Decisions
- ADR 001 (Callback-Based Spawning): Relies on Bun's native TS support.
- ADR 002 (Two-Tier Communication): Uses `SharedArrayBuffer` and `Atomics`, which work in both runtimes, but the worker entry point is the blocker.

## Planned Future Enhancement
**Node.js support** is tracked as a future milestone. It would require:
1. Pre-compiling `worker-bootstrap.ts` to JS during build.
2. Updating `supervisor.ts` to use the JS path in Node.js environments.
3. Testing with `tsx` or `ts-node` loader.
4. CI matrix for both Bun and Node.js.

This is **not prioritized** for the initial release.
