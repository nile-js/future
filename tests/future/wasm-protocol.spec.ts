import { describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  DEFAULT_WASM_MAX_FRAME_BYTES,
  WASM_FRAME_PREFIX,
  decodeGuestLine,
  encodeHostFrame,
} from "../../src/future/wasm/protocol";
import {
  normalizeGuestPath,
  resolveFsMounts,
  seedSandboxMounts,
  syncMountsBackToHost,
} from "../../src/future/wasm/fs-sync";
import type { WasmFileSystem } from "../../src/future/types";

function createInMemoryFs(): {
  readonly fs: WasmFileSystem;
  readonly files: Map<string, Uint8Array>;
} {
  const files = new Map<string, Uint8Array>();
  const dirs = new Set<string>(["/"]);
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();

  const fs: WasmFileSystem = {
    readFile: async (path) => {
      const data = files.get(path);
      if (!data) throw new Error(`ENOENT: ${path}`);
      return new Uint8Array(data);
    },
    readText: async (path) => decoder.decode(await fs.readFile(path)),
    writeFile: async (path, data) => {
      files.set(path, typeof data === "string" ? encoder.encode(data) : new Uint8Array(data));
    },
    writeText: async (path, text) => {
      files.set(path, encoder.encode(text));
    },
    mkdir: async (path) => {
      dirs.add(path);
    },
    readDir: async (dir) => {
      const prefix = dir.endsWith("/") ? dir : `${dir}/`;
      const seen = new Map<string, { name: string; kind: "file" | "directory"; size: number }>();
      for (const [path, bytes] of files) {
        if (!path.startsWith(prefix)) continue;
        const rest = path.slice(prefix.length);
        const slash = rest.indexOf("/");
        if (slash === -1) {
          seen.set(rest, { name: rest, kind: "file", size: bytes.byteLength });
        } else {
          const name = rest.slice(0, slash);
          if (!seen.has(name)) seen.set(name, { name, kind: "directory", size: 0 });
        }
      }
      return [...seen.values()];
    },
    stat: async (path) => {
      const data = files.get(path);
      if (data) return { kind: "file", size: data.byteLength };
      if (dirs.has(path)) return { kind: "directory", size: 0 };
      throw new Error(`ENOENT: ${path}`);
    },
    remove: async (path) => {
      files.delete(path);
      dirs.delete(path);
    },
    rename: async (from, to) => {
      const data = files.get(from);
      if (!data) throw new Error(`ENOENT: ${from}`);
      files.delete(from);
      files.set(to, data);
    },
  };

  return { fs, files };
}

describe("wasm protocol", () => {
  it("encodes valid host frames as newline-delimited JSON", () => {
    const res = encodeHostFrame({
      message: { v: 1, type: "MSG", msg: { msg: "go", data: { a: 1 }, from: "host" } },
    });
    expect(res.isOk).toBe(true);
    if (res.isOk) {
      expect(res.value.endsWith("\n")).toBe(true);
      expect(JSON.parse(res.value)).toEqual({
        v: 1,
        type: "MSG",
        msg: { msg: "go", data: { a: 1 }, from: "host" },
      });
    }
  });

  it("rejects host frames exceeding maxFrameBytes", () => {
    const res = encodeHostFrame({
      message: { v: 1, type: "MSG", msg: { msg: "big", data: "x".repeat(200), from: "host" } },
      maxFrameBytes: 64,
    });
    expect(res.isErr).toBe(true);
    if (res.isErr) expect(res.error).toContain("exceeds maxFrameBytes");
  });

  it("rejects circular host payloads without throwing", () => {
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    const res = encodeHostFrame({
      message: { v: 1, type: "MSG", msg: { msg: "loop", data: cyclic, from: "host" } },
    });
    expect(res.isErr).toBe(true);
  });

  it("ignores unprefixed stdout noise from user code", () => {
    expect(decodeGuestLine({ line: "hello from print()" })).toEqual({ kind: "ignore" });
    expect(decodeGuestLine({ line: '{"v":1,"type":"READY"}' })).toEqual({ kind: "ignore" });
  });

  it("decodes valid prefixed guest frames", () => {
    const ready = decodeGuestLine({ line: `${WASM_FRAME_PREFIX}{"v":1,"type":"READY"}` });
    expect(ready).toEqual({ kind: "frame", frame: { v: 1, type: "READY" } });

    const send = decodeGuestLine({
      line: `${WASM_FRAME_PREFIX}{"v":1,"type":"SEND","msg":"result","data":{"n":42}}`,
    });
    expect(send).toEqual({
      kind: "frame",
      frame: { v: 1, type: "SEND", msg: "result", data: { n: 42 } },
    });
  });

  it("rejects malformed JSON, invalid schema, and oversized guest frames", () => {
    const badJson = decodeGuestLine({ line: `${WASM_FRAME_PREFIX}{broken` });
    expect(badJson.kind).toBe("invalid");

    const badSchema = decodeGuestLine({ line: `${WASM_FRAME_PREFIX}{"v":2,"type":"READY"}` });
    expect(badSchema.kind).toBe("invalid");

    const huge = decodeGuestLine({
      line: `${WASM_FRAME_PREFIX}{"v":1,"type":"SEND","msg":"big","data":"${"a".repeat(200)}"}`,
      maxFrameBytes: 64,
    });
    expect(huge.kind).toBe("invalid");
    expect(DEFAULT_WASM_MAX_FRAME_BYTES).toBe(1_048_576);
  });
});

describe("wasm fs-sync", () => {
  it("normalizes guest paths under /workspace and rejects traversal", () => {
    expect(normalizeGuestPath("data/in")).toBe("/workspace/data/in");
    expect(normalizeGuestPath("/data/out/")).toBe("/workspace/data/out");
    expect(normalizeGuestPath("/workspace/already")).toBe("/workspace/already");
    expect(() => normalizeGuestPath("/data/../secret")).toThrow("traversal disallowed");
  });

  it("seeds host directory copy-on-write and only writes back when syncOnClose is true", async () => {
    const dir = mkdtempSync(join(tmpdir(), "future-wasm-fs-"));
    try {
      const roFile = join(dir, "ro.txt");
      const rwDir = join(dir, "rw");
      writeFileSync(roFile, "original-ro");
      const mem = createInMemoryFs();

      // Create nested host dir with one file
      const { mkdirSync } = await import("node:fs");
      mkdirSync(rwDir, { recursive: true });
      writeFileSync(join(rwDir, "note.txt"), "before");

      const mounts = resolveFsMounts({
        "/ro.txt": roFile,
        "/rw": { path: rwDir, syncOnClose: true },
      });

      await seedSandboxMounts({ fs: mem.fs, mounts });
      expect(await mem.fs.readText("/workspace/ro.txt")).toBe("original-ro");
      expect(await mem.fs.readText("/workspace/rw/note.txt")).toBe("before");

      // Mutate both inside sandbox
      await mem.fs.writeText("/workspace/ro.txt", "mutated-ro");
      await mem.fs.writeText("/workspace/rw/note.txt", "after");
      await mem.fs.writeText("/workspace/rw/new.txt", "created");

      await syncMountsBackToHost({ fs: mem.fs, mounts });

      // Copy-on-write mount untouched; syncOnClose mount updated
      expect(readFileSync(roFile, "utf8")).toBe("original-ro");
      expect(readFileSync(join(rwDir, "note.txt"), "utf8")).toBe("after");
      expect(readFileSync(join(rwDir, "new.txt"), "utf8")).toBe("created");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
