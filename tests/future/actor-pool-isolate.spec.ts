import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createActor, createCluster, createIsolate, createScheduler, createStore, createSupervisor } from "../../index";
import { createWasmWithBackend, WASM_FRAME_PREFIX } from "../../src/future/wasm";
import type { WasmBackend, WasmLaunchSpec, WasmProcessHandle } from "../../src/future/wasm";
import type { Message, PoolStateEvent, VmMessage, WasmFileSystem, WasmMessage } from "../../index";

type DoubledPayload = { readonly value: number; readonly worker?: number };
type EchoPayload = { readonly id: number };
type ReplyPayload = { readonly upper: string };
type CountPayload = { readonly n: number };
type KvEntry = { readonly key: string; readonly value: string };
type KvKey = { readonly key: string };
type MockHostFrame = {
  readonly type: string;
  readonly msg?: { readonly msg?: string; readonly data?: { readonly n?: number } };
};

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

function createMockWasmBackend(params: {
  readonly delayMs?: number;
  readonly hangOnMsg?: string;
}): {
  readonly backend: WasmBackend;
  readonly spawnCount: () => number;
} {
  let spawns = 0;

  const backend: WasmBackend = {
    createSandbox: async (_spec: WasmLaunchSpec) => {
      const slotNum = ++spawns;
      const lines: string[] = [];
      let done = false;
      let waiter: (() => void) | null = null;
      let resolveExit!: (info: { readonly exitCode: number; readonly reason: string }) => void;
      const exited = new Promise<{ readonly exitCode: number; readonly reason: string }>((r) => {
        resolveExit = r;
      });

      const push = (line: string): void => {
        if (done) return;
        lines.push(line);
        waiter?.();
        waiter = null;
      };

      const finish = (code: number, reason: string): void => {
        if (done) return;
        done = true;
        waiter?.();
        waiter = null;
        resolveExit({ exitCode: code, reason });
      };

      const stdoutIterable = (async function* (): AsyncIterable<string> {
        while (true) {
          if (lines.length > 0) {
            yield lines.shift()!;
            continue;
          }
          if (done) return;
          await new Promise<void>((r) => { waiter = r; });
        }
      })();

      const stderrIterable = (async function* (): AsyncIterable<string> {
        // empty
      })();

      return {
        fs: noopFs,
        spawn: async (): Promise<WasmProcessHandle> => {
          queueMicrotask(() => {
            push(`${WASM_FRAME_PREFIX}${JSON.stringify({ v: 1, type: "READY" })}`);
          });
          return {
            stdoutLines: () => stdoutIterable,
            stderrLines: () => stderrIterable,
            wait: () => exited,
            closeStdin: async () => {},
            writeStdin: async (line: string) => {
              if (done) return;
              const trimmed = line.trim();
              if (!trimmed) return;
              const frame = JSON.parse(trimmed) as MockHostFrame;
              if (frame.type === "STOP") {
                push(`${WASM_FRAME_PREFIX}${JSON.stringify({ v: 1, type: "CLOSED" })}`);
                finish(0, "stopped");
                return;
              }
              if (frame.type === "MSG") {
                if (params.hangOnMsg && frame.msg?.msg === params.hangOnMsg) {
                  return;
                }
                const respond = (): void => {
                  if (done) return;
                  push(
                    `${WASM_FRAME_PREFIX}${JSON.stringify({
                      v: 1,
                      type: "SEND",
                      msg: "done",
                      data: { value: (frame.msg?.data?.n ?? 0) * 2, worker: slotNum },
                    })}`,
                  );
                };
                if (params.delayMs && params.delayMs > 0) {
                  setTimeout(respond, params.delayMs);
                } else {
                  queueMicrotask(respond);
                }
              }
            },
            kill: async () => {
              finish(137, "killed");
            },
          };
        },
        close: async () => {
          finish(0, "closed");
        },
      };
    },
  };

  return { backend, spawnCount: () => spawns };
}

describe("createActor standalone & pool/sidecar option", () => {
  it("runs a standalone actor from an inline callback without a manual supervisor", async () => {
    const actor = createActor((self, msg) => {
      if (msg.msg === "double") {
        const payload = msg.data as CountPayload;
        self.send("doubled", { value: payload.n * 2 });
      }
    });

    try {
      const reply = await new Promise<Message>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("standalone actor timeout")), 5000);
        actor.on("msg", (m) => {
          if (m.msg === "doubled") {
            clearTimeout(timer);
            resolve(m);
          }
        });
        const ack = actor.receive("double", { n: 21 });
        expect(ack.isOk).toBe(true);
      });

      expect((reply.data as DoubledPayload).value).toBe(42);
      expect(actor.stats().size).toBe(1);
    } finally {
      actor.stop();
    }
  });

  it("supports stringified handler source and file source in createActor", async () => {
    const stringActor = createActor(`(self, msg) => {
      if (msg.msg === "ping") self.send("pong", { value: msg.data.n + 1 });
    }`);

    const dir = mkdtempSync(join(tmpdir(), "future-actor-file-"));
    const file = join(dir, "actor.ts");
    writeFileSync(
      file,
      `export default function (self: any, msg: any) {
        if (msg.msg === "upper") {
          self.send("reply", { upper: String(msg.data.text).toUpperCase() });
        }
      }`,
    );
    const fileActor = createActor({ file });

    try {
      const [strReply, fileReply] = await Promise.all([
        new Promise<Message>((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("string actor timeout")), 5000);
          stringActor.on("msg", (m) => {
            if (m.msg === "pong") { clearTimeout(t); resolve(m); }
          });
          expect(stringActor.receive("ping", { n: 9 }).isOk).toBe(true);
        }),
        new Promise<Message>((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("file actor timeout")), 5000);
          fileActor.on("msg", (m) => {
            if (m.msg === "reply") { clearTimeout(t); resolve(m); }
          });
          expect(fileActor.receive("upper", { text: "actor" }).isOk).toBe(true);
        }),
      ]);

      expect((strReply.data as DoubledPayload).value).toBe(10);
      expect((fileReply.data as ReplyPayload).upper).toBe("ACTOR");
    } finally {
      stringActor.stop();
      fileActor.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("runs a persistent sidecar (pool: true) with busy/idle/queue events and stats()", async () => {
    const sidecar = createActor(
      async (self, msg) => {
        const payload = msg.data as EchoPayload;
        await new Promise((r) => setTimeout(r, 40));
        self.send("done", { id: payload.id });
      },
      { pool: true },
    );

    const busyEvents: PoolStateEvent[] = [];
    const idleEvents: PoolStateEvent[] = [];
    const queueEvents: PoolStateEvent[] = [];
    const received: number[] = [];

    sidecar.on("busy", (ev) => busyEvents.push(ev));
    sidecar.on("idle", (ev) => idleEvents.push(ev));
    sidecar.on("queue", (ev) => queueEvents.push(ev));
    sidecar.on("msg", (m) => {
      if (m.msg === "done") received.push((m.data as EchoPayload).id);
    });

    try {
      expect(sidecar.stats().size).toBe(1);
      expect(sidecar.stats().idle).toBe(1);

      const results = await Promise.all([
        sidecar.receive("job", { id: 1 }, { timeout: 5000 }),
        sidecar.receive("job", { id: 2 }, { timeout: 5000 }),
        sidecar.receive("job", { id: 3 }, { timeout: 5000 }),
      ]);

      for (const r of results) expect(r.isOk).toBe(true);
      expect(received).toEqual([1, 2, 3]);
      expect(busyEvents.length).toBeGreaterThanOrEqual(1);
      expect(queueEvents.some((ev) => ev.queued > 0)).toBe(true);
      expect(idleEvents.length).toBeGreaterThanOrEqual(1);

      const finalStats = sidecar.stats();
      expect(finalStats.size).toBe(1);
      expect(finalStats.busy).toBe(0);
      expect(finalStats.idle).toBe(1);
      expect(finalStats.queued).toBe(0);
      expect(finalStats.completed).toBe(3);
    } finally {
      sidecar.stop();
    }
  });

  it("enforces maxQueue backpressure, replaces hung slots on timeout, and rotates with recycleAfter", async () => {
    const actor = createActor(
      async (self, msg) => {
        if (msg.msg === "hang") {
          await new Promise(() => {});
          return;
        }
        const payload = msg.data as CountPayload;
        await new Promise((r) => setTimeout(r, 30));
        self.send("ok", { value: payload.n * 2 });
      },
      { pool: { size: 1, maxQueue: 1, timeout: 250, recycleAfter: 2 } },
    );

    const replies: number[] = [];
    actor.on("msg", (m) => {
      if (m.msg === "ok") replies.push((m.data as DoubledPayload).value);
    });

    try {
      // 1 running + 1 queued + 3rd rejected immediately with POOL_EXHAUSTED
      const p1 = actor.receive("work", { n: 1 }, { timeout: 5000 });
      const p2 = actor.receive("work", { n: 2 }, { timeout: 5000 });
      const overflow = actor.receive("work", { n: 3 });
      expect(overflow.isErr).toBe(true);
      if (overflow.isErr) {
        expect(overflow.category).toBe("POOL_EXHAUSTED");
      }

      const [r1, r2] = await Promise.all([p1, p2]);
      expect(r1.isOk).toBe(true);
      expect(r2.isOk).toBe(true);
      // recycleAfter: 2 should have replaced the slot after 2 completed jobs
      expect(actor.stats().replaced).toBeGreaterThanOrEqual(1);

      // Hung job times out and auto-replaces the hung slot so the next job succeeds
      const hung = await actor.receive("hang", {}, { timeout: 200 });
      expect(hung.isErr).toBe(true);
      if (hung.isErr) {
        expect(hung.category).toBe("SEND_TIMEOUT");
      }
      expect(actor.stats().replaced).toBeGreaterThanOrEqual(2);

      const afterRecover = await actor.receive("work", { n: 10 }, { timeout: 5000 });
      expect(afterRecover.isOk).toBe(true);
      expect(replies).toContain(20);
    } finally {
      actor.stop();
    }
  }, 15_000);

  it("enriches outer-scope ReferenceError with an actionable hint", async () => {
    const actor = createActor((_self, _msg) => {
      // @ts-expect-error deliberate unbound identifier inside isolated worker
      return missingOuterHelper();
    });

    try {
      const errMsg = await new Promise<string>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("error event timeout")), 5000);
        actor.on("error", (ev) => {
          clearTimeout(t);
          resolve(ev.error);
        });
        actor.receive("trigger");
      });

      expect(errMsg).toContain("missingOuterHelper");
      expect(errMsg).toContain("isolated context");
      expect(errMsg).toContain("{ file }");
    } finally {
      actor.stop();
    }
  });
});

describe("createIsolate unified VM and WASM factory + pool", () => {
  it("supports createIsolate with type: 'vm' using callback, string, and pool", async () => {
    const strVm = createIsolate(
      `(self, msg) => {
        if (msg.msg === "double") self.send("doubled", { value: msg.data.n * 2 });
      }`,
      { type: "vm" },
    );

    const pooledVm = createIsolate(
      async (self, msg) => {
        if (msg.msg === "hang") {
          await new Promise(() => {});
          return;
        }
        const payload = msg.data as CountPayload;
        await new Promise((r) => setTimeout(r, 30));
        self.send("doubled", { value: payload.n * 3 });
      },
      { type: "vm", pool: { size: 2, timeout: 300 } },
    );

    const pooledReplies: number[] = [];
    const idleEvents: PoolStateEvent[] = [];
    pooledVm.on("idle", (ev) => idleEvents.push(ev));
    pooledVm.on("msg", (m: VmMessage) => {
      if (m.msg === "doubled") pooledReplies.push((m.data as DoubledPayload).value);
    });

    try {
      const strReply = await new Promise<VmMessage>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("string vm timeout")), 5000);
        strVm.on("msg", (m) => {
          if (m.msg === "doubled") { clearTimeout(t); resolve(m); }
        });
        expect(strVm.receive("double", { n: 11 }).isOk).toBe(true);
      });
      expect((strReply.data as DoubledPayload).value).toBe(22);

      // Run 4 jobs across 2 warm VM slots
      const batch = await Promise.all([
        pooledVm.receive("work", { n: 1 }, { timeout: 5000 }),
        pooledVm.receive("work", { n: 2 }, { timeout: 5000 }),
        pooledVm.receive("work", { n: 3 }, { timeout: 5000 }),
        pooledVm.receive("work", { n: 4 }, { timeout: 5000 }),
      ]);
      for (const r of batch) expect(r.isOk).toBe(true);
      expect(pooledReplies.sort((a, b) => a - b)).toEqual([3, 6, 9, 12]);
      expect(pooledVm.stats().completed).toBe(4);
      expect(idleEvents.length).toBeGreaterThanOrEqual(1);

      // Hung VM slot auto-replaces on timeout
      const hung = await pooledVm.receive("hang", {}, { timeout: 200 });
      expect(hung.isErr).toBe(true);
      if (hung.isErr) expect(hung.category).toBe("SEND_TIMEOUT");
      expect(pooledVm.stats().replaced).toBeGreaterThanOrEqual(1);

      const recovered = await pooledVm.receive("work", { n: 5 }, { timeout: 5000 });
      expect(recovered.isOk).toBe(true);
      expect(pooledReplies).toContain(15);
    } finally {
      await strVm.stop();
      await pooledVm.stop();
    }
  }, 15_000);

  it("supports pooled WASM isolates with queueing, stats, and hung-slot replacement", async () => {
    const { backend, spawnCount } = createMockWasmBackend({ delayMs: 25, hangOnMsg: "hang" });
    const wasmPool = createWasmWithBackend({
      source: "(self, msg) => {}",
      options: { pool: { size: 2, maxQueue: 2, timeout: 150 } },
      backend,
    });

    const outputs: number[] = [];
    const busyEvents: PoolStateEvent[] = [];
    const idleEvents: PoolStateEvent[] = [];
    wasmPool.on("busy", (ev) => busyEvents.push(ev));
    wasmPool.on("idle", (ev) => idleEvents.push(ev));
    wasmPool.on("msg", (m: WasmMessage) => {
      if (m.msg === "done") outputs.push((m.data as DoubledPayload).value);
    });

    try {
      expect(spawnCount()).toBe(2);
      expect(wasmPool.stats().size).toBe(2);

      const results = await Promise.all([
        wasmPool.receive("calc", { n: 1 }, { timeout: 3000 }),
        wasmPool.receive("calc", { n: 2 }, { timeout: 3000 }),
        wasmPool.receive("calc", { n: 3 }, { timeout: 3000 }),
        wasmPool.receive("calc", { n: 4 }, { timeout: 3000 }),
      ]);
      for (const r of results) expect(r.isOk).toBe(true);
      expect(outputs.sort((a, b) => a - b)).toEqual([2, 4, 6, 8]);
      expect(busyEvents.length).toBeGreaterThanOrEqual(1);
      expect(idleEvents.length).toBeGreaterThanOrEqual(1);

      const hung = await wasmPool.receive("hang", {}, { timeout: 120 });
      expect(hung.isErr).toBe(true);
      if (hung.isErr) expect(hung.category).toBe("SEND_TIMEOUT");
      expect(wasmPool.stats().replaced).toBeGreaterThanOrEqual(1);
      expect(spawnCount()).toBe(3);

      const after = await wasmPool.receive("calc", { n: 7 }, { timeout: 3000 });
      expect(after.isOk).toBe(true);
      expect(outputs).toContain(14);
    } finally {
      await wasmPool.stop();
    }
  });
});

describe("supervisor & cluster routing to pooled actors", () => {
  it("routes supervisor.send and remote cluster messages into a named pooled actor using full instances", async () => {
    const clusterWorkers = createCluster({
      name: "pool-net",
      transport: "http",
      listen: { port: 0 },
      secret: "pool-test-secret-0123456789abcdef",
    });
    const workersPort = (await clusterWorkers.ready()).port;

    const clusterApi = createCluster({
      name: "pool-net",
      transport: "http",
      listen: { port: 0 },
      peers: { workers: `http://127.0.0.1:${workersPort}` },
      secret: "pool-test-secret-0123456789abcdef",
    });
    await clusterApi.ready();

    const supApi = createSupervisor({ node: "api", cluster: clusterApi });
    const supWorkers = createSupervisor({ node: "workers", cluster: clusterWorkers });

    const handled: number[] = [];
    let resolveBoth!: () => void;
    const bothHandled = new Promise<void>((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("pooled cluster reply timeout")), 5000);
      resolveBoth = () => { clearTimeout(t); resolve(); };
    });

    const mailer = supWorkers.spawn(
      async (self, msg) => {
        const payload = msg.data as CountPayload;
        self.send("sent", { value: payload.n });
      },
      { name: "mailer", pool: 2 },
    );

    mailer.on("msg", (m) => {
      if (m.msg === "sent") {
        handled.push((m.data as DoubledPayload).value);
        if (handled.length === 2) resolveBoth();
      }
    });

    try {
      // Target-first local supervisor.send(mailer, ...) using full actor instance
      const localRes = await supWorkers.send(mailer, "email", { n: 1 }, { timeout: 5000 });
      expect(localRes.isOk).toBe(true);

      // Target-first remote cluster send omitting cluster (inherited from supApi)
      const remoteRes = await supApi.send(
        { node: "workers", actor: "mailer" },
        "email",
        { n: 2 },
        { timeout: 5000 },
      );
      expect(remoteRes.isOk).toBe(true);

      await bothHandled;
      await new Promise((r) => setTimeout(r, 20));
      expect(handled.sort((a, b) => a - b)).toEqual([1, 2]);
      expect(mailer.stats().completed).toBe(2);
    } finally {
      await supApi.shutdown();
      await supWorkers.shutdown();
      await clusterApi.close();
      await clusterWorkers.close();
    }
  }, 15_000);

  it("supports target-first send/fanOut, await actor.stop(), string createStore, shorthand resources, supervisor.use, and duration scheduler", async () => {
    const dir = mkdtempSync(join(tmpdir(), "future-dx-store-"));
    const store = createStore(join(dir, "dx.db"));
    const kv = new Map<string, string>();
    let released = false;

    const sup = createSupervisor({
      node: "dx-node",
      store,
      resources: {
        kv: {
          set: (raw) => {
            const entry = raw as KvEntry;
            kv.set(entry.key, entry.value);
            return "ok";
          },
          get: {
            handler: (raw) => kv.get((raw as KvKey).key) ?? null,
          },
          release: () => { released = true; },
        },
      },
    });

    const sched = createScheduler();
    try {
      // 1. Target-first self.send(msg.from, ...) & ctx.send(target, ...)
      const responder = sup.spawn(async (self, msg, ctx) => {
        if (msg.msg === "ask") {
          const payload = msg.data as CountPayload;
          await ctx.resources.kv!.set!({ key: "last", value: String(payload.n) });
          const saved = await ctx.resources.kv!.get!({ key: "last" });
          await self.send(msg.from, "answered", { value: Number(saved) * 2 });
        } else if (msg.msg === "share-box") {
          await ctx.write("box-out", { value: 77 }, { share: "owner" });
        }
      }, { name: "responder" });

      const caller = sup.spawn(async (self, msg, ctx) => {
        if (msg.msg === "start") {
          await ctx.send({ node: "dx-node", actor: "responder" }, "ask", { n: 21 });
        } else if (msg.msg === "answered") {
          self.send("done", msg.data);
        }
      }, { name: "caller" });

      const reply = await new Promise<Message>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("target-first reply timeout")), 5000);
        caller.on("msg", (m) => { if (m.msg === "done") { clearTimeout(t); resolve(m); } });
        void sup.send(caller, "start");
      });
      expect((reply.data as DoubledPayload).value).toBe(42);

      // 2. Targets-first supervisor.fanOut([a, b], msg, data, { concurrency })
      const fanOutHits: number[] = [];
      const a = sup.spawn((self, msg) => { self.send("hit", msg.data); });
      const b = sup.spawn((self, msg) => { self.send("hit", msg.data); });
      a.on("msg", (m) => { if (m.msg === "hit") fanOutHits.push((m.data as CountPayload).n); });
      b.on("msg", (m) => { if (m.msg === "hit") fanOutHits.push((m.data as CountPayload).n); });
      const report = await sup.fanOut([a, b], "ping", { n: 5 }, { concurrency: 2 });
      expect(report.fulfilled).toBe(2);
      expect(report.failed).toBe(0);

      // 3. supervisor.use(msg, fn) reads Tier 2 box directly from supervisor.on("msg")
      const boxMsg = await new Promise<Message>((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("supervisor.use timeout")), 5000);
        const unsub = sup.on("msg", (m) => {
          if (m.msg === "box-out" && m.handle) {
            clearTimeout(t);
            unsub();
            resolve(m);
          }
        });
        void sup.send(responder, "share-box");
      });
      const boxVal = sup.use(boxMsg, (reader) => (reader.json() as DoubledPayload).value);
      expect(boxVal.isOk).toBe(true);
      if (boxVal.isOk) expect(boxVal.value).toBe(77);

      // 4. Uniform await actor.stop()
      await a.stop();
      expect(a.receive("ping").isErr).toBe(true);

      // 5. Human duration string in scheduler.every("25ms", ...)
      let ticks = 0;
      const job = sched.every("25ms", () => { ticks++; });
      await new Promise((r) => setTimeout(r, 85));
      job.cancel();
      expect(ticks).toBeGreaterThanOrEqual(2);
    } finally {
      sched.stop();
      await sup.shutdown();
      store.close();
      rmSync(dir, { recursive: true, force: true });
    }
    expect(released).toBe(true);
  });

  it("supports group.spawn with { pool } and cleans up on group.stopAll()", async () => {
    const sup = createSupervisor({ node: "grp-node" });
    const group = sup.createGroup({ strategy: "one-for-one" });
    const pooled = group.spawn(
      (self, msg) => {
        const payload = msg.data as CountPayload;
        self.send("ok", { value: payload.n });
      },
      { name: "grp-pool", pool: 2 },
    );

    try {
      const res = await pooled.receive("ping", { n: 5 }, { timeout: 5000 });
      expect(res.isOk).toBe(true);
      expect(pooled.stats().completed).toBe(1);

      group.stopAll();
      const afterStop = pooled.receive("ping", { n: 6 });
      expect(afterStop.isErr).toBe(true);
    } finally {
      await sup.shutdown();
    }
  });
});
