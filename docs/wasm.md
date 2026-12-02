# WASM Isolates

`createWasm` runs code inside a WebAssembly sandbox with the same minimal handle shape as `createVm` (`id`, `send`, `receive`, `close`). Use it to isolate untrusted JavaScript, run Python scripts, or execute compiled WASI/WASIX binaries (Rust, Go, Zig, C) and relay results back through Future's JSON message layer.

Install the optional peer package when using WASM isolates:

```bash
bun add @wasmer/sdk
```

## Quick start

### JavaScript (default runtime)

Pass a callback using the same `(self, msg, ctx)` shape as `createVm`:

```typescript
import { createWasm, println } from "@nilejs/future";

const isolate = createWasm((self, msg, ctx) => {
  ctx.match(msg as { msg: string; data?: { value: number } }, {
    double: (m) => self.emit("result", { value: m.data!.value * 2 }),
    _: (m) => self.emit("error", { reason: String(m?.msg) }),
  });
});

isolate.receive((m) => println(m.msg, m.data));
isolate.send({ msg: "double", data: { value: 21 } });
await isolate.close();
```

### Python

Pass inline Python code with `runtime: "python"`, or pass a file path via `{ file }`:

```typescript
import { createWasm, println } from "@nilejs/future";

const py = createWasm(
  `
def on_message(self, msg, ctx):
    if msg.get("msg") == "stats":
        vals = msg["data"]["values"]
        self.emit("result", {"mean": sum(vals) / len(vals)})
`,
  { runtime: "python" },
);

py.receive((m) => println(m.msg, m.data));
py.send({ msg: "stats", data: { values: [10, 20, 30] } });
await py.close();
```

Inside Python, `self.id`, `self.emit(msg, data)`, `ctx.is_cancelled`, and `ctx.terminate()` mirror the JS surface. Use `entry` to select a handler name other than `on_message`.

### Loading from files (`{ file }`)

Pass `{ file: "./path" }` instead of inline code. `createWasm` infers the runtime from the extension (`.py` → `"python"`, `.wasm`/`.webc` → `"binary"`, `.js`/`.mjs` → `"js"`):

```typescript
const py = createWasm({ file: "./workers/stats.py" });
```

The same `{ file }` form also works in `createVm({ file: "./untrusted.ts" })` and `supervisor.spawn({ file: "./worker.ts" })` for modules with a default-exported handler.

### Compiled `.wasm` binaries (Rust, Go, Zig, C)

Pass a `Uint8Array` or `{ file: "./plugin.wasm" }`:

```typescript
const bin = createWasm(wasmBytes); // runtime inferred as "binary"
bin.receive((m) => println(m.msg, m.data));
bin.send({ msg: "parse", data: { input: "..." } });
await bin.close();
```

A raw WASI/WASIX module speaks a compact framed JSON protocol over `stdin`/`stdout`:

- **Host → guest (`stdin`, newline-delimited JSON)**:
  - `{"v":1,"type":"INIT","id":"wasm-..."}`
  - `{"v":1,"type":"MSG","msg":...}`
  - `{"v":1,"type":"CLOSE"}`
- **Guest → host (`stdout`, prefixed with `\u001e` ASCII Record Separator + JSON + `\n`)**:
  - `\u001e{"v":1,"type":"READY"}`
  - `\u001e{"v":1,"type":"SEND","msg":"tag","data":...}`
  - `\u001e{"v":1,"type":"ERROR","error":"..."}`
  - `\u001e{"v":1,"type":"CLOSED"}`

Lines on `stdout` without the `\u001e` prefix are ignored, so normal `print()` or `console.log()` output inside guest code never corrupts message framing.

## Permissions (deny by default)

Every sandbox starts locked down:

| Permission | Default | Opt-in behavior |
|---|---|---|
| `permissions.network` | `false` | `true` enables outbound TCP/DNS |
| `permissions.fs` | `false` | `true` enables `isolate.fs` against virtual `/workspace`; object map seeds host paths into `/workspace` |
| `permissions.env` | `{}` | Explicit key-value allowlist only; host `process.env` is never inherited |

### Filesystem mounts and `isolate.fs`

Host mounts are copied into the sandbox virtual filesystem under `/workspace` (copy-on-write by default so guest code cannot alter host files). Set `syncOnClose: true` on a mount to write changes back when `close()` completes cleanly:

```typescript
const py = createWasm(
  { file: "./workers/report.py" },
  {
    permissions: {
      env: { MODE: "batch" },
      fs: {
        "/input.csv": "./data/input.csv",                        // copy-on-write
        "/out": { path: "./reports", syncOnClose: true },        // writes back on close()
      },
    },
    timeoutMs: 10_000,
  },
);

// Available when permissions.fs is enabled (paths anchor under /workspace)
const summary = await py.fs?.readText("/out/summary.txt");
await py.close();
```

## Advanced options

- `files`: Virtual in-memory files mounted under `/workspace` at startup.
- `packages`: Extra packages loaded into the sandbox environment.
- `command` / `args`: Override the executable command and arguments.
- `timeoutMs`: Kill the isolate if a sent message gets no response within this window.
- `startupTimeoutMs`: Abort startup if the guest does not signal readiness (default 30s).
- `maxFrameBytes`: Cap single framed message size across stdio (default 1 MiB).
- `cache`: Package cache location (`string` directory, `"memory"`, or `false`).

## Limits

- Messages cross the WASM boundary as JSON; Tier 2 shared memory stays local to worker actors.
- First-time use of `"js"` or `"python"` downloads and caches the runtime package locally; subsequent runs reuse the cache.
- Sandbox filesystem paths are anchored inside `/workspace`; `..` traversal is rejected.
