# WASM Isolates

Run sandboxed JavaScript, Python, or compiled WebAssembly binaries with deny-by-default permissions and Future's message layer

`createIsolate(source, { type: "wasm", ... })` (and `createWasm(source, options)`) uses the same handle shape as actors and OS process VMs: `receive(msg, data?, policy?)` delivers work into the isolate, `on("msg" | "start" | "exit" | "error" | "busy" | "idle" | "queue", fn)` reacts to outputs and pool state, `stats()` inspects live capacity, and `stop()` shuts the isolate down. Pass `pool: true`, `pool: N`, or `pool: { size, maxQueue, timeout, recycleAfter }` to run a persistent sidecar or self-healing warm pool of sandboxes.

## Quick start

### JavaScript (default runtime)

Pass a callback using the same `(self, msg, ctx)` shape as an actor:

```typescript
import { createWasm } from "@nilejs/future";
import { println } from "@nilejs/future/fp";

type DoubleInput = { readonly value: number };

const isolate = createWasm((self, msg, ctx) => {
  ctx.match(msg, {
    "math.double": (m) => {
      const input = m.data as DoubleInput;
      self.send("math.result", { value: input.value * 2 });
    },
    _: (m) => self.send("math.error", { reason: m.msg }),
  });
});

isolate.on("msg", (m) => println(m.msg, m.data));
isolate.receive("math.double", { value: 21 } satisfies DoubleInput);
await isolate.stop();
```

### Python

Pass inline Python with `runtime: "python"`, or load a `.py` file with `{ file }`:

```typescript
import { createWasm } from "@nilejs/future";
import { println } from "@nilejs/future/fp";

const py = createWasm(
  `
def on_message(self, msg, ctx):
    if msg.get("msg") == "analytics.score":
        vals = msg["data"]["values"]
        self.send("analytics.scored", {"mean": sum(vals) / len(vals)})
`,
  { runtime: "python" },
);

py.on("msg", (m) => println(m.msg, m.data));
py.receive("analytics.score", { values: [10, 20, 30] });
await py.stop();
```

Inside Python, `self.id`, `self.send(msg, data)`, `self.receive(msg, data)`, `ctx.is_cancelled`, and `ctx.stop()` mirror the JavaScript surface. Set `entry` to use a handler name other than `on_message`.

### Loading from files (`{ file }`)

Pass `{ file: "./path" }` instead of inline code. We infer the runtime from the extension (`.py` becomes `"python"`, `.wasm` or `.webc` becomes `"binary"`, `.js` or `.mjs` becomes `"js"`):

```typescript
const py = createWasm({ file: "./workers/stats.py" });
```

The same `{ file }` form also works in `createVm({ file: "./untrusted.ts" })` and `supervisor.spawn({ file: "./worker.ts" })` for modules exporting a default handler.

### Compiled `.wasm` binaries (Rust, Go, Zig, C)

Pass a `Uint8Array` or `{ file: "./plugin.wasm" }`:

```typescript
const bin = createWasm(wasmBytes); // runtime inferred as "binary"
bin.on("msg", (m) => println(m.msg, m.data));
bin.receive("parser.run", { input: "..." });
await bin.stop();
```

A raw WASI/WASIX binary communicates over `stdin` and `stdout` using a framed JSON protocol:

- **Host to guest (`stdin`, newline-delimited JSON):**
  - `{"v":1,"type":"INIT","id":"wasm-..."}`
  - `{"v":1,"type":"MSG","msg":{"msg":"parse","data":{"input":"..."}}}`
  - `{"v":1,"type":"CLOSE"}`
- **Guest to host (`stdout`, prefixed with `\u001e` + JSON + `\n`):**
  - `\u001e{"v":1,"type":"READY"}`
  - `\u001e{"v":1,"type":"SEND","msg":"tag","data":...}`
  - `\u001e{"v":1,"type":"ERROR","error":"..."}`
  - `\u001e{"v":1,"type":"CLOSED"}`

Regular `print()` or `console.log()` lines without the `\u001e` prefix are ignored, so guest logging never breaks message framing.

## Permissions (deny by default)

Every WASM sandbox starts locked down:

| Permission | Default | Opt-in behavior |
|---|---|---|
| `permissions.network` | `false` | `true` enables outbound TCP and DNS |
| `permissions.fs` | `false` | `true` enables `isolate.fs` against virtual `/workspace`; an object map mounts host files into `/workspace` |
| `permissions.env` | `{}` | Explicit key-value allowlist only; host `process.env` is never inherited |

### Filesystem mounts and `isolate.fs`

Host mounts copy files into the sandbox virtual filesystem under `/workspace` (copy-on-write by default so guest code cannot alter host files). Set `syncOnClose: true` on a mount to write changes back when `stop()` finishes cleanly:

```typescript
const py = createWasm(
  { file: "./workers/report.py" },
  {
    permissions: {
      env: { MODE: "batch" },
      fs: {
        "/input.csv": "./data/input.csv",                  // copy-on-write
        "/out": { path: "./reports", syncOnClose: true },  // writes back on stop()
      },
    },
    timeoutMs: 10_000,
  },
);

const summary = await py.fs?.readText("/out/summary.txt");
await py.stop();
```

## Advanced options

| Option | Purpose |
|---|---|
| `pool` | `true` (persistent sidecar), `N` (warm pool of `N`), or `{ size, maxQueue, timeout, recycleAfter }` |
| `files` | Virtual in-memory files mounted under `/workspace` at startup |
| `packages` | Extra packages loaded into the sandbox environment |
| `command` / `args` | Override the executable command and arguments |
| `timeoutMs` | Stop the isolate if a delivered message gets no response within this window |
| `startupTimeoutMs` | Abort startup if the guest does not signal readiness (default 30 seconds) |
| `maxFrameBytes` | Cap single framed message size across stdio (default 1 MiB) |
| `cache` | Package cache location (`string` directory, `"memory"`, or `false`) |

## Error handling

`isolate.receive(msg, data?, policy?)` returns a `FutureResult<void>` immediately (or a promise when a `SendPolicy` is supplied). Calling `receive` after `stop()` returns an `Err` with category `ISOLATE_CLOSED`. Listen to `"msg"`, `"start"`, `"exit"`, and `"error"` via `isolate.on(event, fn)`.

## Constraints

- Messages cross the WASM boundary as JSON; Tier 2 shared memory stays local to worker actors.
- First-time use of `"js"` or `"python"` downloads and caches the runtime package locally; later runs reuse the cache.
- Sandbox filesystem paths anchor inside `/workspace`; `..` traversal is rejected.

## See Also

- [Architecture](./architecture.md)
- [Messaging](./messaging.md)
- [Supervision](./supervision.md)
