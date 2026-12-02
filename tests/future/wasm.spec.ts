import { describe, expect, it, vi } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createWasm, createWasmWithBackend, WASM_FRAME_PREFIX } from "../../src/future/wasm";
import type { WasmBackend, WasmLaunchSpec, WasmProcessHandle } from "../../src/future/wasm";
import type { WasmFileSystem, WasmMessage } from "../../src/future/types";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ============================================================================
// Deterministic mock backend for fast lifecycle & permission unit tests
// ============================================================================

type MockControl = {
  readonly pushStdout: (line: string) => void;
  readonly pushStderr: (line: string) => void;
  readonly exitProcess: (exitCode: number, reason: string) => void;
  readonly stdinLines: string[];
  readonly specs: WasmLaunchSpec[];
  readonly killed: () => boolean;
  readonly closed: () => boolean;
};

function createAsyncLineQueue(): {
  readonly push: (line: string) => void;
  readonly end: () => void;
  readonly iterable: () => AsyncIterable<string>;
} {
  const buffer: string[] = [];
  let done = false;
  let waiter: (() => void) | null = null;

  return {
    push: (line: string) => {
      if (done) return;
      buffer.push(line);
      waiter?.();
      waiter = null;
    },
    end: () => {
      done = true;
      waiter?.();
      waiter = null;
    },
    iterable: async function* () {
      while (true) {
        while (buffer.length > 0) yield buffer.shift()!;
        if (done) return;
        await new Promise<void>((r) => { waiter = r; });
      }
    },
  };
}

function createMockBackend(opts?: { readonly bootDelayMs?: number }): {
  readonly backend: WasmBackend;
  readonly control: MockControl;
} {
  const stdout = createAsyncLineQueue();
  const stderr = createAsyncLineQueue();
  const stdinLines: string[] = [];
  const specs: WasmLaunchSpec[] = [];
  let killed = false;
  let sandboxClosed = false;
  let resolveWait!: (res: { exitCode: number; reason: string }) => void;
  const waitPromise = new Promise<{ exitCode: number; reason: string }>((r) => { resolveWait = r; });

  const noopFs: WasmFileSystem = {
    readFile: async () => new Uint8Array(),
    readText: async () => "",
    writeFile: async () => {},
    writeText: async () => {},
    mkdir: async () => {},
    readDir: async () => [],
    stat: async () => ({ kind: "file", size: 0 }),
    remove: async () => {},
    rename: async () => {},
  };

  const backend: WasmBackend = {
    createSandbox: async (spec) => {
      specs.push(spec);
      if (opts?.bootDelayMs) await wait(opts.bootDelayMs);
      return {
        fs: noopFs,
        spawn: async (): Promise<WasmProcessHandle> => ({
          writeStdin: async (data) => { stdinLines.push(data); },
          closeStdin: async () => {},
          stdoutLines: () => stdout.iterable(),
          stderrLines: () => stderr.iterable(),
          wait: () => waitPromise,
          kill: async () => {
            killed = true;
            stdout.end();
            stderr.end();
            resolveWait({ exitCode: 137, reason: "terminated" });
          },
        }),
        close: async () => {
          sandboxClosed = true;
        },
      };
    },
  };

  return {
    backend,
    control: {
      pushStdout: stdout.push,
      pushStderr: stderr.push,
      exitProcess: (exitCode, reason) => {
        stdout.end();
        stderr.end();
        resolveWait({ exitCode, reason });
      },
      stdinLines,
      specs,
      killed: () => killed,
      closed: () => sandboxClosed,
    },
  };
}

// ============================================================================
// Unit tests (mock backend — fast, offline, deterministic)
// ============================================================================

describe("createWasm (lifecycle & permissions)", () => {
  it("enforces deny-by-default permissions (network=false, fs disabled, empty env)", async () => {
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      backend,
    });

    expect(w.runtime).toBe("js");
    expect(w.fs).toBeUndefined();

    await wait(30);
    expect(control.specs).toHaveLength(1);
    expect(control.specs[0]!.network).toBe(false);
    expect(control.specs[0]!.env).toEqual({});

    await w.close();
    expect(control.closed()).toBe(true);
  });

  it("enables opted-in permissions (network, env, fs)", async () => {
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      options: {
        permissions: {
          network: true,
          fs: true,
          env: { APP_MODE: "sandbox" },
        },
      },
      backend,
    });

    expect(w.fs).toBeDefined();
    await wait(30);
    expect(control.specs[0]!.network).toBe(true);
    expect(control.specs[0]!.env).toEqual({ APP_MODE: "sandbox" });

    await w.close();
  });

  it("buffers messages sent before READY, flushes after INIT, and ignores stray stdout", async () => {
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      backend,
    });

    const received: WasmMessage[] = [];
    w.receive((m) => received.push(m));

    // Send before READY
    w.send({ n: 1 });
    w.send({ n: 2 });
    await wait(20);
    expect(control.stdinLines).toHaveLength(0);

    // Emit stray stdout + READY + SEND
    control.pushStdout("console.log noise");
    control.pushStdout(`${WASM_FRAME_PREFIX}{"v":1,"type":"READY"}`);
    await wait(20);

    expect(control.stdinLines.map((l) => JSON.parse(l))).toEqual([
      { v: 1, type: "INIT", id: w.id },
      { v: 1, type: "MSG", msg: { n: 1 } },
      { v: 1, type: "MSG", msg: { n: 2 } },
    ]);

    control.pushStdout("more noise");
    control.pushStdout(`${WASM_FRAME_PREFIX}{"v":1,"type":"SEND","msg":"done","data":{"sum":3}}`);
    await wait(20);

    expect(received).toEqual([{ msg: "done", data: { sum: 3 }, from: w.id }]);
    await w.close();
  });

  it("surfaces ERROR frames and closes the isolate", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      backend,
    });

    await wait(20);
    control.pushStdout(`${WASM_FRAME_PREFIX}{"v":1,"type":"ERROR","error":"division by zero"}`);
    await wait(30);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining(`[wasm ${w.id}]`));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("division by zero"));
    expect(control.closed()).toBe(true);
    errSpy.mockRestore();
  });

  it("detects unexpected guest exit and includes captured stderr", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      backend,
    });

    await wait(20);
    control.pushStderr("fatal trap in guest");
    control.exitProcess(1, "exited");
    await wait(30);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("unexpectedly"));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("fatal trap in guest"));
    expect(control.closed()).toBe(true);
    errSpy.mockRestore();
  });

  it("kills isolate when per-message timeoutMs expires", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const { backend, control } = createMockBackend();
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      options: { timeoutMs: 60 },
      backend,
    });

    await wait(20);
    control.pushStdout(`${WASM_FRAME_PREFIX}{"v":1,"type":"READY"}`);
    await wait(20);
    w.send({ hang: true });
    await wait(120);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("timed out"));
    expect(control.killed()).toBe(true);
    expect(control.closed()).toBe(true);
    errSpy.mockRestore();
  });

  it("cleans up sandbox cleanly if close() is called while still booting", async () => {
    const { backend, control } = createMockBackend({ bootDelayMs: 60 });
    const w = createWasmWithBackend({
      source: (self, msg) => self.emit("ok", msg),
      backend,
    });

    await w.close();
    expect(control.closed()).toBe(true);
  });

  it("validates invalid source/runtime combinations and missing files synchronously", () => {
    const { backend } = createMockBackend();
    expect(() =>
      createWasmWithBackend({
        source: (self) => self.emit("ok"),
        options: { runtime: "python" },
        backend,
      }),
    ).toThrow('Function callbacks require runtime "js"');

    expect(() =>
      createWasmWithBackend({
        source: new Uint8Array([0, 97, 115, 109]),
        options: { runtime: "js" },
        backend,
      }),
    ).toThrow('Binary Uint8Array input requires runtime "binary"');

    expect(() =>
      createWasmWithBackend({
        source: { file: "/nonexistent/script.py" },
        backend,
      }),
    ).toThrow("WASM source file not found");
  });
});

// ============================================================================
// End-to-end Wasmer sandbox tests (offline via local .wasmer cache)
// ============================================================================

describe("createWasm (real WASM sandboxes)", () => {
  it(
    "runs a JS callback in WASM (default runtime) with ctx.match, async, and stray console.log",
    async () => {
      const w = createWasm(async (self, msg, ctx) => {
        console.log("debug noise inside wasm js");
        await ctx.match(msg as { msg: string; data?: { value: number } }, {
          double: async (m) => {
            await new Promise((r) => setTimeout(r, 15));
            self.emit("result", { value: m.data!.value * 2 });
          },
          stop: () => ctx.terminate(),
          _: (m) => self.emit("unknown", { tag: m?.msg }),
        });
      });

      try {
        expect(w.runtime).toBe("js");

        const doubled = await new Promise<WasmMessage>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("js wasm timeout")), 25_000);
          w.receive((m) => {
            if (m.msg === "result") {
              clearTimeout(timer);
              resolve(m);
            }
          });
          w.send({ msg: "double", data: { value: 21 } });
        });

        expect(doubled.msg).toBe("result");
        expect((doubled.data as { value: number }).value).toBe(42);
        expect(doubled.from).toBe(w.id);

        w.send({ msg: "stop" });
        await wait(200);
      } finally {
        await w.close();
      }
    },
    30_000,
  );

  it(
    "runs inline Python in WASM and relays structured JSON messages cleanly",
    async () => {
      const py = createWasm(
        `
def on_message(self, msg, ctx):
    print("noisy debug line from python")
    if msg.get("msg") == "stats":
        vals = msg["data"]["values"]
        self.emit("result", {"count": len(vals), "mean": sum(vals) / len(vals)})
    elif msg.get("msg") == "stop":
        ctx.terminate()
`,
        { runtime: "python" },
      );

      try {
        expect(py.runtime).toBe("python");

        const res = await new Promise<WasmMessage>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("python wasm timeout")), 25_000);
          py.receive((m) => {
            if (m.msg === "result") {
              clearTimeout(timer);
              resolve(m);
            }
          });
          py.send({ msg: "stats", data: { values: [10, 20, 30, 40] } });
        });

        expect(res.from).toBe(py.id);
        expect(res.data).toEqual({ count: 4, mean: 25 });
      } finally {
        await py.close();
      }
    },
    30_000,
  );

  it(
    "runs a Python { file } with permissions.env isolation and permissions.fs mounts (copy-on-write + syncOnClose)",
    async () => {
      const dir = mkdtempSync(join(tmpdir(), "future-wasm-py-file-"));
      const scriptPath = join(dir, "worker.py");
      const roPath = join(dir, "input.txt");
      const outDir = join(dir, "out");
      const { mkdirSync } = await import("node:fs");
      mkdirSync(outDir, { recursive: true });
      writeFileSync(roPath, "from-host-file");
      writeFileSync(
        scriptPath,
        `
import os

def on_message(self, msg, ctx):
    with open("/workspace/data/input.txt", "r") as f:
        text = f.read().strip()
    with open("/workspace/data/input.txt", "w") as f:
        f.write("mutated-in-sandbox")
    with open("/workspace/out/report.txt", "w") as f:
        f.write(f"processed:{text}:{os.environ.get('GREETING', '')}")
    self.emit("done", {
        "greeting": os.environ.get("GREETING"),
        "leakedPath": os.environ.get("HOME"),
        "text": text,
    })
`,
      );

      const py = createWasm(
        { file: scriptPath },
        {
          permissions: {
            env: { GREETING: "hi-wasm" },
            fs: {
              "/data/input.txt": roPath,
              "/out": { path: outDir, syncOnClose: true },
            },
          },
        },
      );

      try {
        expect(py.runtime).toBe("python");
        expect(py.fs).toBeDefined();

        const res = await new Promise<WasmMessage>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("python file wasm timeout")), 25_000);
          py.receive((m) => {
            if (m.msg === "done") {
              clearTimeout(timer);
              resolve(m);
            }
          });
          py.send({ msg: "run" });
        });

        expect(res.data).toEqual({
          greeting: "hi-wasm",
          leakedPath: null,
          text: "from-host-file",
        });
        expect(await py.fs!.readText("/out/report.txt")).toBe("processed:from-host-file:hi-wasm");

        await py.close();

        // Copy-on-write host file must be untouched; syncOnClose dir must contain written report
        expect(readFileSync(roPath, "utf8")).toBe("from-host-file");
        expect(readFileSync(join(outDir, "report.txt"), "utf8")).toBe("processed:from-host-file:hi-wasm");
      } finally {
        await py.close();
        rmSync(dir, { recursive: true, force: true });
      }
    },
    30_000,
  );

  it(
    "kills a hung Python WASM isolate without blocking the host event loop",
    async () => {
      const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
      const hung = createWasm(
        `
import time
def on_message(self, msg, ctx):
    while True:
        time.sleep(0.05)
`,
        { runtime: "python", timeoutMs: 300 },
      );

      try {
        let hostTicked = false;
        setTimeout(() => { hostTicked = true; }, 50);

        hung.send({ msg: "loop" });
        await wait(2500);

        expect(hostTicked).toBe(true);
      } finally {
        await hung.close();
        errSpy.mockRestore();
      }
    },
    30_000,
  );

  it(
    "runs a JS { file } in WASM (infers runtime 'js')",
    async () => {
      const dir = mkdtempSync(join(tmpdir(), "future-wasm-js-file-"));
      const scriptPath = join(dir, "handler.mjs");
      writeFileSync(
        scriptPath,
        `export default function (self, msg) {
          self.emit("reply", { upper: String(msg.text).toUpperCase() });
        }`,
      );

      const w = createWasm({ file: scriptPath });
      try {
        expect(w.runtime).toBe("js");

        const res = await new Promise<WasmMessage>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("js file wasm timeout")), 25_000);
          w.receive((m) => {
            if (m.msg === "reply") {
              clearTimeout(timer);
              resolve(m);
            }
          });
          w.send({ text: "hello" });
        });

        expect(res.data).toEqual({ upper: "HELLO" });
      } finally {
        await w.close();
        rmSync(dir, { recursive: true, force: true });
      }
    },
    30_000,
  );

  it(
    "runs a raw compiled WASI .wasm binary (runtime 'binary') offline",
    async () => {
      const payload = new TextEncoder().encode(
        `${WASM_FRAME_PREFIX}{"v":1,"type":"READY"}\n` +
        `${WASM_FRAME_PREFIX}{"v":1,"type":"SEND","msg":"from-binary","data":{"ok":true}}\n` +
        `${WASM_FRAME_PREFIX}{"v":1,"type":"CLOSED"}\n`,
      );
      const wasmBytes = buildWasiStdoutModule(payload);
      const bin = createWasm(wasmBytes);

      try {
        expect(bin.runtime).toBe("binary");

        const res = await new Promise<WasmMessage>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("binary wasm timeout")), 15_000);
          bin.receive((m) => {
            if (m.msg === "from-binary") {
              clearTimeout(timer);
              resolve(m);
            }
          });
        });

        expect(res.msg).toBe("from-binary");
        expect(res.data).toEqual({ ok: true });
        expect(res.from).toBe(bin.id);
      } finally {
        await bin.close();
      }
    },
    20_000,
  );
});

/** Build a minimal WASI preview1 module whose `_start` writes `payload` to stdout (fd 1). */
function buildWasiStdoutModule(payload: Uint8Array): Uint8Array {
  const leb = (n: number): number[] => {
    const out: number[] = [];
    let v = n >>> 0;
    do {
      let b = v & 0x7f;
      v >>>= 7;
      if (v !== 0) b |= 0x80;
      out.push(b);
    } while (v !== 0);
    return out;
  };
  const str = (s: string): number[] => {
    const b = [...new TextEncoder().encode(s)];
    return [...leb(b.length), ...b];
  };
  const sec = (id: number, body: number[]): number[] => [id, ...leb(body.length), ...body];
  const u32le = (n: number): number[] => [n & 0xff, (n >>> 8) & 0xff, (n >>> 16) & 0xff, (n >>> 24) & 0xff];

  const typeSec = sec(1, [
    2,
    0x60, 4, 0x7f, 0x7f, 0x7f, 0x7f, 1, 0x7f, // type 0: (i32, i32, i32, i32) -> (i32)
    0x60, 0, 0,                                // type 1: () -> ()
  ]);
  const importSec = sec(2, [
    1,
    ...str("wasi_snapshot_preview1"),
    ...str("fd_write"),
    0x00, 0, // func index 0, type 0
  ]);
  const funcSec = sec(3, [1, 1]); // func index 1, type 1 (_start)
  const memSec = sec(5, [1, 0x00, 1]); // 1 page (64 KiB)
  const exportSec = sec(7, [
    2,
    ...str("memory"), 0x02, 0,
    ...str("_start"), 0x00, 1,
  ]);
  const startBody = [
    0,                   // 0 locals
    0x41, 1,             // i32.const 1 (stdout fd)
    0x41, 0,             // i32.const 0 (iovs ptr)
    0x41, 1,             // i32.const 1 (iovs len)
    0x41, 8,             // i32.const 8 (nwritten ptr)
    0x10, 0,             // call 0 (fd_write)
    0x1a,                // drop
    0x0b,                // end
  ];
  const codeSec = sec(10, [1, ...leb(startBody.length), ...startBody]);
  const dataBytes = [
    ...u32le(16),             // iov.buf = 16
    ...u32le(payload.length), // iov.len
    ...u32le(0),              // nwritten
    ...u32le(0),              // padding
    ...payload,
  ];
  const dataSec = sec(11, [
    1,
    0, 0x41, 0, 0x0b, // memory 0, offset i32.const 0
    ...leb(dataBytes.length),
    ...dataBytes,
  ]);

  return new Uint8Array([
    0x00, 0x61, 0x73, 0x6d, // \0asm
    0x01, 0x00, 0x00, 0x00, // version 1
    ...typeSec,
    ...importSec,
    ...funcSec,
    ...memSec,
    ...exportSec,
    ...codeSec,
    ...dataSec,
  ]);
}
