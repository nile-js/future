# Intent: WASM Isolate (`createWasm`) + File Source QoL (`{ file }`)

Status: **implemented** (559/559 tests pass across 33 files, typecheck clean, build clean).

## Goal
Add a WebAssembly isolate primitive (`createWasm`) with `createVm`-aligned ergonomics for safe, polyglot execution (JS default, Python, raw WASI/WASIX `.wasm` binaries) relayed through Future's JSON message layer — without exposing Wasmer internals in the public API. Add coherent `{ file: string }` source input across `createWasm`, `createVm`, and `supervisor.spawn` / `group.spawn`.

## Phase 0 Verified Facts (Bun 1.4.5 + `@wasmer/sdk@0.19.1`)
- `@wasmer/sdk/node` initializes cleanly in ~130–315ms and exits cleanly on `wasmer.close()` (no hanging handles or worker crashes).
- `python/python@=3.13.20` (`python -u`) and `wasmer/edgejs@0.2.0` (`node`) both support interactive piped `stdin`/`stdout`/`stderr`, run offline once cached, and support forced `process.kill()` (~150ms on hung infinite loop).
- EdgeJS `process.exit(0)` does not synchronously unwind the current callback turn — guest JS shim must set `isCancelled`, close readline, and `return` immediately.
- `@wasmer/sdk@0.19.1` provides virtual in-memory `sandbox.fs` (`SandboxFileSystem`), `network: { mode: "disabled" | "host" }`, `env`, `files`, and `wasmer.packages.load(bytes)` for raw WASI/WASIX `.wasm`/`.webc`. Host directory mounts are implemented safely by seeding host files into `sandbox.fs` (copy-on-write by default; opt-in `syncOnClose`).

## What Changes
1. **New module `src/future/wasm/`** (factories only, no classes, ≤400 LOC/file, `safeTry`):
   - `protocol.ts`: `\x1e`-prefixed NDJSON codec (`v: 1`), Zod validation, `maxFrameBytes` cap (default 1 MiB), stray stdout filtering. Mirrors `MainToVmMessage` / `VmToMainMessage` (`INIT`, `MSG`, `CLOSE` / `READY`, `SEND`, `ERROR`, `CLOSED`).
   - `backend.ts`: Internal `WasmBackend` contract + lazy refcounted `@wasmer/sdk/node` implementation (auto-closes shared `Wasmer` client when last active isolate closes) + injectable backend seam for deterministic offline tests.
   - `js-guest.ts`: Embedded `/workspace/_future_guest.js` reconstructing serialized callbacks or running inline/file JS with `self` (`id`, `emit`), `ctx` (`isCancelled`, `terminate`, `match`), and bare `match` global.
   - `python-guest.ts`: Embedded `/workspace/_future_guest.py` loading inline/file Python code and invoking `on_message(self, msg, ctx)` (configurable via `entry`) with `self` (`id`, `emit`) and `ctx` (`is_cancelled`, `terminate`).
   - `fs-sync.ts`: Safe host-to-sandbox directory/file seeding + optional `syncOnClose` write-back when `permissions.fs` configures host mounts.
   - `index.ts`: `createWasm(source, options?)` factory returning `Wasm` (`id`, `runtime`, `send`, `receive`, `close`, `fs?`).
2. **Types & Exports**:
   - `src/future/types.ts`: `FileSource`, `ActorSource`, `VmSource`, `WasmId`, `WasmRuntime`, `WasmPermissions`, `WasmFsMount`, `WasmOptions`, `WasmSelf`, `WasmContext`, `WasmCallback`, `WasmSource`, `WasmMessage`, `WasmFileSystem`, `Wasm`, `MainToWasmMessage`, `WasmToMainMessage`.
   - `src/future/index.ts`: Export `createWasm` and WASM/FileSource types.
3. **Coherent `{ file }` Source QoL**:
   - `src/future/vm.ts` + `src/future/vm-bootstrap.ts`: Accept `VmCallback | FileSource`; bootstrap dynamically imports default export from resolved file path and buffers pre-init messages.
   - `src/future/supervisor.ts` + `src/future/worker-bootstrap.ts` + `src/future/group-manager.ts`: Accept `ActorCallback | FileSource` in `spawn` and group restarts; worker bootstrap imports default export cleanly.
4. **Packaging & Build**:
   - `package.json`: `@wasmer/sdk` as optional peer dependency (`peerDependencies` + `peerDependenciesMeta`) and devDependency.
   - `tsdown.config.ts`: Mark `@wasmer/sdk` and `@wasmer/sdk/node` external (`neverBundle`) so users not using `createWasm` pay zero bundle cost.
   - `.gitignore`: Ignore `.wasmer/`.

## Expected Impact & Tradeoffs
- Zero breaking changes to existing worker actors, `createVm`, or the 532 existing tests.
- Deny-by-default sandbox: `network: false`, `fs: false`, `env: {}`. Every capability is explicit opt-in via `permissions`.
- Wasmer is fully hidden behind `WasmBackend` — swapping WASM engines later breaks zero public callers.
- Tier 2 `SharedArrayBuffer` does not cross the WASM linear memory boundary; communication uses Tier 1 JSON envelopes (same boundary as `createVm` and remote actors).
