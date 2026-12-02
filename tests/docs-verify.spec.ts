/**
 * Verifies that every code snippet in README.md and docs/*.md runs against the
 * real implementation. Snippets are adapted only where they reference
 * external context (db, pool, untrustedTransform, fragileComputation) or use
 * "@nilejs/future" (unresolvable in-repo) — API usage is kept verbatim.
 */

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { Ok, Err, option } from "slang-ts";
import {
  createCapability,
  createCluster,
  createScheduler,
  createStore,
  createSupervisor,
  createVm,
  createWasm,
  match,
  matchAll,
} from "../index";
import type { ActorRef, Message } from "../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ============================================================================
// README — Featured Example
// ============================================================================

describe("README featured example", () => {
  it("runs the full actor write/use flow", async () => {
    const supervisor = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 5, boxSize: "1mb" },
      timeouts: { defaultLeaseMs: 5000 },
    });

    const actor = supervisor.spawn(async (self, msg, ctx) => {
      const { input } = msg.data as { input: string };
      self.send("started", { input });

      // Heavy computation inlined — outer scope is not available to callbacks
      const result = await (async () => ({ text: input.toUpperCase() }))();

      const writeResult = await ctx.write("done", { text: result.text }, { share: "owner" });
      if (writeResult.isErr) {
        self.send("error", { reason: writeResult.error });
      }
    });

    const events: string[] = [];
    const skipped: string[] = [];
    actor.subscribe((msg) => {
      match(msg, {
        started: (m) => events.push(`started:${(m.data as { input: string }).input}`),
        done: (m) => {
          const read = actor.use(m, (reader) => reader.json() as { text: string });
          if (read.isOk) {
            events.push(`read:${JSON.stringify(read.value)}`);
          }
        },
        _: (m) => skipped.push(m.msg),
      });
    });

    actor.receive("process", { input: "process me" });
    await wait(800);

    expect(events).toContain("started:process me");
    expect(events).toContain('read:{"text":"PROCESS ME"}');

    actor.stop();
    await supervisor.shutdown();
  });
});

// ============================================================================
// README — createVm example
// ============================================================================

describe("README createVm example", () => {
  it("runs the vm receive/subscribe/stop flow", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      ctx.match(msg, {
        transform: (m) => self.send("result", { safe: String(m.data) }),
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const received = new Promise<{ msg: string; data?: unknown }>((resolve) => {
      vm.subscribe((m) => {
        match(m, {
          result: (r) => resolve(r),
          _: (r) => resolve(r),
        });
      });
      vm.receive("transform", "hello");
    });
    const m = await received;
    expect(m.msg).toBe("result");
    expect((m.data as { safe: string }).safe).toBe("hello");

    await vm.stop();
  });
});

// ============================================================================
// docs/wasm.md — createWasm Python example
// ============================================================================

describe("docs/wasm.md createWasm example", () => {
  it(
    "runs the documented Python createWasm receive/subscribe/stop flow",
    async () => {
      const py = createWasm(
        `
def on_message(self, msg, ctx):
    if msg.get("msg") == "stats":
        vals = msg["data"]["values"]
        self.send("result", {"mean": sum(vals) / len(vals)})
`,
        { runtime: "python" },
      );

      try {
        const received = await new Promise<{ msg: string; data?: unknown }>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error("docs wasm timeout")), 25_000);
          py.subscribe((m) => {
            if (m.msg === "result") {
              clearTimeout(timer);
              resolve(m);
            }
          });
          py.receive("stats", { values: [10, 20, 30] });
        });
        expect(received.msg).toBe("result");
        expect(received.data).toEqual({ mean: 20 });
      } finally {
        await py.stop();
      }
    },
    30_000,
  );
});

// ============================================================================
// README — API Reference
// ============================================================================

describe("README API reference", () => {
  it("supervisor.spawn/createGroup/stop/subscribe/shutdown/getDiagnostics", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
      strategy: "one-for-one",
      retry: { max: 3, backoff: "exponential" },
    });

    const actor = sup.spawn(async (self) => { self.send("hi"); }, { name: "named", timeoutMs: 1000 });
    const group = sup.createGroup({ strategy: "one-for-one", retry: { max: 2, backoff: "exponential", delayMs: 50 } });

    const skipped: string[] = [];
    const m = await new Promise<Message>((resolve) => {
      sup.subscribe((msg) => {
        match(msg, {
          hi: (h) => resolve(h),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });
    expect(m.msg).toBe("hi");
    expect(m.from).toEqual(actor.address);

    sup.stop(actor.id);
    group.stopAll();

    const diag = sup.getDiagnostics();
    if (diag.isOk) expect(typeof diag.value.activeActors).toBe("number");

    await sup.shutdown();
  });

  it("actor.receive/subscribe/stop/getDiagnostics/link/monitor", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const a = sup.spawn(async (self, msg) => {
      match(msg, {
        go: () => self.send("pong"),
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });
    const b = sup.spawn(async () => {});

    a.link(b);
    a.monitor(b);

    const skipped: string[] = [];
    const m = await new Promise<Message>((resolve) => {
      a.subscribe((msg) => {
        match(msg, {
          pong: (p) => resolve(p),
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive("go");
    });
    expect(m.msg).toBe("pong");

    const diag = a.getDiagnostics();
    if (diag.isOk) expect(typeof diag.value.messageCount).toBe("number");

    a.stop();
    await sup.shutdown();
  });

  it("unified match handles Result, Option, and Message; matchAll handles primitives", async () => {
    const r = match(Ok(42), { Ok: (o) => o.value, Err: () => 0 });
    expect(r).toBe(42);

    const e = match(Err("boom"), { Ok: () => "ok", Err: (err) => err.error });
    expect(e).toBe("boom");

    const s = match(option<string>("hi"), { Some: (v) => v.value, None: () => "empty" });
    expect(s).toBe("hi");

    const n = match(option<string>(null), { Some: () => "hit", None: () => "empty" });
    expect(n).toBe("empty");

    const hits: string[] = [];
    matchAll("progress", {
      progress: () => hits.push("progress"),
      _: () => hits.push("fallback"),
    });
    expect(hits).toEqual(["progress"]);
  });
});

// ============================================================================
// docs/shared-memory.md — read/use flow, write flows, fmt
// ============================================================================

describe("docs/shared-memory.md", () => {
  it("read flow: ctx.write in actor; actor.use on main", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 4, boxSize: 4096 },
      timeouts: { defaultLeaseMs: 3000 },
    });

    const writer = sup.spawn(async (self, _msg, ctx) => {
      const r = await ctx.write("payload", { hello: "world" }, { share: "owner" });
      if (r.isErr) self.send("write-err", { e: r.error });
    });

    const m = await new Promise<Message>((resolve) => {
      const skipped: string[] = [];
      writer.subscribe((msg) => {
        match(msg, {
          payload: (p) => resolve(p),
          _: (u) => skipped.push(u.msg),
        });
      });
      writer.receive("go");
    });

    const read = writer.use(m, (reader) => (reader.json() as { hello: string }).hello);
    expect(read.isOk).toBe(true);
    if (read.isOk) expect(read.value).toBe("world");

    const diag = sup.getDiagnostics();
    if (diag.isOk) expect(diag.value.memoryPool.boxesInUse).toBe(0);

    await sup.shutdown();
  });

  it("fmt: alloc/encode/decode/from/json/string", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const skipped: string[] = [];
    const results = new Promise<Record<string, unknown>>((resolve) => {
      const actor = sup.spawn(async (self, _msg, ctx) => {
        const buf = ctx.fmt.alloc(1024);
        const u8 = ctx.fmt.alloc.u8(256);
        const i32 = ctx.fmt.alloc.i32(64);
        const f64 = ctx.fmt.alloc.f64(32);

        self.send("results", {
          bufTypes: [buf instanceof Uint8Array, u8 instanceof Uint8Array, i32 instanceof Int32Array, f64 instanceof Float64Array],
          encoded: ctx.fmt.decode(ctx.fmt.encode({ key: "value" })),
          fromStr: ctx.fmt.decode(ctx.fmt.from("hello")),
          fromObj: ctx.fmt.decode(ctx.fmt.from({ name: "kizz" })),
          json: ctx.fmt.json.decode(ctx.fmt.json.encode({ a: 1 })),
          str: ctx.fmt.string.decode(ctx.fmt.string.encode("hello")),
        });
      });
      actor.subscribe((m) => {
        match(m, {
          results: (r) => resolve(r.data as Record<string, unknown>),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });

    const r = await results;
    expect(r.bufTypes).toEqual([true, true, true, true]);
    expect(r.encoded).toEqual({ key: "value" });
    expect(r.fromStr).toBe("hello");
    expect(r.fromObj).toEqual({ name: "kizz" });
    expect(r.json).toEqual({ a: 1 });
    expect(r.str).toBe("hello");

    await sup.shutdown();
  });
});

// ============================================================================
// docs/architecture.md — isOk unwrap on ctx.write Result; match() on messages
// ============================================================================

describe("docs/architecture.md", () => {
  it("isOk unwrap on ctx.write Result; match() dispatches messages", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const hit = await new Promise<string>((resolve) => {
      const actor = sup.spawn(async (self, _msg, ctx) => {
        const writeResult = await ctx.write("r", { n: 1 });
        if (writeResult.isOk) {
          self.send("outcome", { ok: `box:${writeResult.value.boxIndex}` });
        } else {
          self.send("outcome", { err: writeResult.error });
        }
      });
      const skipped: string[] = [];
      actor.subscribe((m) => {
        match(m, {
          outcome: (o) => resolve(JSON.stringify(o.data)),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });

    expect(hit).toContain("box:");

    await sup.shutdown();
  });
});

// ============================================================================
// docs/supervision.md — groups, DOWN, child actors, restricted ref
// ============================================================================

describe("docs/supervision.md", () => {
  it("createGroup + group.spawn + stopAll", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const pipeline = sup.createGroup({
      strategy: "one-for-one",
      retry: { max: 5, backoff: "exponential", delayMs: 100 },
    });
    const actor = pipeline.spawn(async () => {}, { name: "stage-1" });
    expect(typeof actor.id).toBe("string");
    pipeline.stopAll();
    await sup.shutdown();
  });

  it("DOWN message delivered to monitoring actor's subscribers with address + reason", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const victim = sup.spawn(async () => {});
    const watcher = sup.spawn(async () => {});
    watcher.monitor(victim);

    const skipped: string[] = [];
    const m = await new Promise<Message>((resolve) => {
      watcher.subscribe((msg) => {
        match(msg, {
          DOWN: (d) => resolve(d),
          _: (u) => skipped.push(u.msg),
        });
      });
      victim.stop();
    });
    expect((m.data as { address: { node: string; actor: string }; reason: string }).address).toEqual(victim.address);
    expect(typeof (m.data as { reason: string }).reason).toBe("string");
    await sup.shutdown();
  });

  it("ctx.spawn child actor: receive works; subscribe/read throw", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const report = new Promise<{ childId: string; subResult: string; readResult: string }>((resolve) => {
      const parent = sup.spawn(async (self, msg, ctx) => {
        ctx.match(msg, {
          spawn: async () => {
            const child = await ctx.spawn(async (selfChild, msgChild, ctxChild) => {
              ctxChild.match(msgChild, {
                task: (t) => selfChild.send("done", { value: (t.data as { value: number }).value * 2 }),
                _: (u) => selfChild.send("error", { reason: `unknown message: ${u.msg}` }),
              });
            });
            child.receive("task", { value: 42 });
            let subResult = "no-throw";
            try { child.subscribe(() => {}); } catch { subResult = "threw"; }
            let readResult = "no-throw";
            try { child.read({} as Message); } catch { readResult = "threw"; }
            self.send("report", { childId: child.id, subResult, readResult });
          },
          _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
        });
      });
      const skipped: string[] = [];
      parent.subscribe((msg) => {
        match(msg, {
          report: (r) => resolve(r.data as { childId: string; subResult: string; readResult: string }),
          _: (u) => skipped.push(u.msg),
        });
      });
      parent.receive("spawn");
    });

    const [r, childDone] = await Promise.all([
      report,
      new Promise<Message>((resolve) => {
        const skipped: string[] = [];
        sup.subscribe((msg) => {
          match(msg, {
            done: (d) => resolve(d),
            _: (u) => skipped.push(u.msg),
          });
        });
      }),
    ]);

    expect(r.childId).toMatch(/^actor-/);
    expect(r.subResult).toBe("threw");
    expect(r.readResult).toBe("threw");
    expect((childDone.data as { value: number }).value).toBe(84);

    await sup.shutdown();
  });

  it("stopping actors: actor.stop / ctx.stop / supervisor.stop", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const a = sup.spawn(async () => {});
    const b = sup.spawn(async (_self, _msg, ctx) => { ctx.stop(); });
    const c = sup.spawn(async () => {});
    a.stop();
    b.receive("quit");
    sup.stop(c.id);
    await wait(200);
    await sup.shutdown();
  });
});

// ============================================================================
// docs/resources.md — resources config, ctx.resources call, release on shutdown
// ============================================================================

describe("docs/resources.md", () => {
  it("configures resources, calls from actor, release hook on shutdown", async () => {
    const db = {
      closeCount: 0,
      query: async (_args: unknown) => [{ id: 1 }],
      close: async () => { db.closeCount++; },
    };

    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
      resources: {
        database: {
          query: {
            input: z.object({ sql: z.string() }),
            output: z.array(z.unknown()),
            handler: async (args) => await db.query(args as { sql: string }),
          },
          release: async () => { await db.close(); },
        },
      },
    });

    const rows = await new Promise<unknown>((resolve) => {
      const actor = sup.spawn(async (self, _msg, ctx) => {
        const database = ctx.resources.database as unknown as { query: (args: { sql: string }) => Promise<unknown> };
        const r = await database.query({ sql: "SELECT 1" });
        self.send("result", { rows: r });
      });
      const skipped: string[] = [];
      actor.subscribe((m) => {
        match(m, {
          result: (r) => resolve((r.data as { rows: unknown }).rows),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });
    expect(rows).toEqual([{ id: 1 }]);

    await sup.shutdown();
    expect(db.closeCount).toBe(1);
  });
});

// ============================================================================
// docs/diagnostics.md — config + getDiagnostics shapes
// ============================================================================

describe("docs/diagnostics.md", () => {
  it("configures diagnostics and reads per-actor + supervisor shapes", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
      diagnostics: {
        enabled: true,
        sampleRate: 1.0,
        track: {
          actorLifetimes: true,
          writeQueueDepth: true,
          bufferUtilization: true,
          authorizationEvents: true,
          inboxDepth: true,
          resourceCallLatency: true,
        },
      },
    });
    const actor = sup.spawn(async (self) => { self.send("hi"); });
    await new Promise<void>((resolve) => {
      const skipped: string[] = [];
      sup.subscribe((m) => {
        match(m, {
          hi: () => resolve(),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });

    const adiag = actor.getDiagnostics();
    expect(adiag.isOk).toBe(true);
    if (adiag.isOk) {
      expect(typeof adiag.value.lifetimeMs).toBe("number");
      expect(typeof adiag.value.heartbeatCount).toBe("number");
      expect(typeof adiag.value.messageCount).toBe("number");
    }

    const sdiag = sup.getDiagnostics();
    expect(sdiag.isOk).toBe(true);
    if (sdiag.isOk) {
      expect(typeof sdiag.value.activeActors).toBe("number");
      expect(typeof sdiag.value.memoryPool.utilization).toBe("number");
    }

    await sup.shutdown();
  });
});

// ============================================================================
// README — owner share auto-delivery to main-thread subscribers
// ============================================================================

describe("README owner-share delivery", () => {
  it("owner share auto-delivers handle to the writer's subscribers", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const writer = sup.spawn(async (self, _msg, ctx) => {
      const r = await ctx.write("owned", { x: 1 }, { share: "owner" });
      if (r.isErr) self.send("write-err", { e: r.error });
    });
    const m = await new Promise<Message>((resolve) => {
      const skipped: string[] = [];
      writer.subscribe((msg) => {
        match(msg, {
          owned: (o) => resolve(o),
          _: (u) => skipped.push(u.msg),
        });
      });
      writer.receive("go");
    });
    expect(m.handle).toBeDefined();
    await sup.shutdown();
  });
});

// ============================================================================
// README — Message Dispatch section (+ mandatory explicit unknown handling)
// ============================================================================

describe("README Message Dispatch", () => {
  it("match() dispatches on msg tag; unknown mail is explicitly handled", async () => {
    const lines: string[] = [];
    const originalLog = console.log;
    console.log = (...args: unknown[]) => { lines.push(args.join(" ")); };
    try {
      const { println } = await import("../index");
      const dispatch = (msg: { msg: string; data?: unknown }) => {
        match(msg, {
          progress: (m) => println("Progress:", (m.data as { percent: number }).percent),
          result: (m) => println("Result:", m.data),
          _: (m) => println("unknown message:", m.msg),
        });
      };
      dispatch({ msg: "progress", data: { percent: 50 } });
      dispatch({ msg: "result", data: "ok" });
      dispatch({ msg: "bogus" });
    } finally {
      console.log = originalLog;
    }
    expect(lines).toEqual(["Progress: 50\n", "Result: ok\n", "unknown message: bogus\n"]);
  });
});

// ============================================================================
// README — Execution model: worker default
// ============================================================================

describe("README Execution model", () => {
  it("defaults to a worker", async () => {
    const supervisor = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 5, boxSize: "1mb" },
      timeouts: { defaultLeaseMs: 5000 },
    });

    const actor = supervisor.spawn((self) => { self.send("ready", {}); });
    expect(actor.address.actor).toBe(actor.id);

    await supervisor.shutdown();
  });
});

// ============================================================================
// README — Tasks section: ctx.task settle envelope + stopTask
// ============================================================================

describe("README Tasks", () => {
  it("task settles with envelope; stopTask cancels; failure keeps actor alive", async () => {
    const supervisor = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
    });
    const agent = supervisor.spawn(async (self, msg, ctx) => {
      match(msg, {
        research: (m) => {
          const { url } = (m.data ?? {}) as { url?: string };
          ctx.task("deep-dive", async (signal) => {
            if (signal.aborted) return "aborted";
            return `paper:${url ?? "unknown"}`;
          }, { timeout: 30_000, retry: 2 });
        },
        cancel: (m) => {
          const { name } = (m.data ?? {}) as { name?: string };
          self.send("abort-result", { value: ctx.stopTask(name ?? "") });
        },
        fail: () => {
          ctx.task("bad", async () => { throw new Error("nope"); });
        },
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const settled = await new Promise<{ name: string; ok: boolean; value?: unknown }>((resolve) => {
      const skipped: string[] = [];
      agent.subscribe((msg) => {
        match(msg, {
          "task-settled": (m) => {
            const s = m.data as { name: string; ok: boolean; value?: unknown };
            if (s.name === "deep-dive") resolve(s);
          },
          _: (u) => skipped.push(u.msg),
        });
      });
      agent.receive("research", { url: "https://example.com/p" });
    });
    expect(settled).toMatchObject({ name: "deep-dive", ok: true, value: "paper:https://example.com/p" });

    const abortResult = await new Promise<boolean>((resolve) => {
      const skipped: string[] = [];
      agent.subscribe((msg) => {
        match(msg, {
          "abort-result": (m) => resolve((m.data as { value: boolean }).value),
          _: (u) => skipped.push(u.msg),
        });
      });
      agent.receive("cancel", { name: "missing" });
    });
    expect(abortResult).toBe(false);

    const failed = await new Promise<{ name: string; ok: boolean }>((resolve) => {
      const skipped: string[] = [];
      agent.subscribe((msg) => {
        match(msg, {
          "task-settled": (m) => {
            const s = m.data as { name: string; ok: boolean };
            if (s.name === "bad") resolve(s);
          },
          _: (u) => skipped.push(u.msg),
        });
      });
      agent.receive("fail");
    });
    expect(failed.ok).toBe(false);
    expect(agent.getDiagnostics().isOk).toBe(true);

    await supervisor.shutdown();
  });
});

// ============================================================================
// README — Addressing section: named address + directed send Result
// ============================================================================

describe("README Addressing", () => {
  it("named address resolves and unclustered remote nodes are rejected", async () => {
    const supervisor = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const greeter = supervisor.spawn((self, msg) => {
      match(msg, {
        greet: (m) => self.send("greeted", { text: (m.data as { text: string }).text }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "greeter" });

    expect(greeter.address).toEqual({ node: supervisor.node, actor: "greeter" });

    const greeted = new Promise<Message>((resolve) => {
      greeter.subscribe((m) => { if (m.msg === "greeted") resolve(m); });
    });

    const result = await supervisor.send("greet", { text: "hi" }, { to: greeter.address });
    expect(result.isOk).toBe(true);
    expect((await greeted).data).toEqual({ text: "hi" });

    const foreign = await supervisor.send("greet", undefined, { to: { node: "other-node", actor: "greeter" } });
    expect(foreign.isErr).toBe(true);
    if (foreign.isErr) {
      expect(foreign.category).toBe("CLUSTER_MISMATCH");
      expect(foreign.error).toContain("local-only");
    }

    await supervisor.shutdown();
  });
});

// ============================================================================
// README — Clusters, Reactive messaging, Fan-out, Capabilities, Data, Scheduling, Persistence
// ============================================================================

describe("README Clusters & Remote", () => {
  it("sends to a cluster-bound actor with the local call shape", async () => {
    const cluster = createCluster({
      name: "compute",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: "docs-cluster-secret-value" },
    });
    await cluster.ready();

    const supervisor = createSupervisor({ node: "node-a", cluster, maxActors: 32 });
    const echo = supervisor.spawn((self, msg) => {
      match(msg, {
        ping: (m) => self.send("pong", m.data),
        _: () => {},
      });
    }, { name: "echo" });

    const reply = new Promise<Message>((resolve) => {
      echo.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    expect((await supervisor.send("ping", { n: 1 }, { to: echo })).isOk).toBe(true);
    expect((await reply).data).toEqual({ n: 1 });

    await supervisor.shutdown();
    await cluster.close();
  });
});

describe("README Reactive Messaging", () => {
  it("replies reactively to msg.from with ctx.send", async () => {
    const supervisor = createSupervisor({ maxActors: 32 });
    const greeter = supervisor.spawn((_self, msg, ctx) => {
      match(msg, {
        greet: (m) => ctx.send("greeted", { text: `hi ${(m.data as { name: string }).name}` }, { to: m.from }),
        _: () => {},
      });
    }, { name: "greeter" });

    const caller = supervisor.spawn((self, msg, ctx) => {
      match(msg, {
        start: (m) => ctx.send("greet", { name: "Ada" }, { to: (m.data as { to: ActorRef["address"] }).to }),
        greeted: (m) => self.send("done", m.data),
        _: () => {},
      });
    }, { name: "caller" });

    const done = new Promise<Message>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "done") resolve(m); });
    });

    const ack = caller.receive("start", { to: greeter.address });
    expect(ack.isOk).toBe(true);
    expect((await done).data).toEqual({ text: "hi Ada" });

    await supervisor.shutdown();
  });
});

describe("README Fan-out", () => {
  it("dispatches to many actors and reports delivery counts", async () => {
    const supervisor = createSupervisor({ maxActors: 32 });
    const seen: number[] = [];
    const workers = [1, 2].map((n) => supervisor.spawn((self, msg) => {
      match(msg, {
        work: (m) => self.send("worked", m.data),
        _: () => {},
      });
    }, { name: `worker-${n}` }));

    const allDone = new Promise<void>((resolve) => {
      supervisor.subscribe((m) => {
        if (m.msg === "worked") {
          seen.push((m.data as { n: number }).n);
          if (seen.length === 2) resolve();
        }
      });
    });

    const report = await supervisor.fanOut("work", undefined, {
      to: workers,
      dataFor: (_target, index) => ({ n: index + 1 }),
    });

    expect(report.fulfilled).toBe(2);
    expect(report.failed).toBe(0);
    await allDone;
    expect(seen.sort((a, b) => a - b)).toEqual([1, 2]);

    await supervisor.shutdown();
  });
});

describe("README Capabilities", () => {
  it("enforces resource calls through a capability", async () => {
    const resources = {
      db: {
        query: {
          input: z.object({}).passthrough(),
          output: z.any(),
          handler: () => ({ ok: true }),
        },
      },
    };
    const readDb = createCapability({ resource: "db", methods: ["query"], maxUses: 10 });
    const supervisor = createSupervisor({
      maxActors: 32,
      resources,
      capabilities: { enforce: true },
    });

    const reader = supervisor.spawn(async (self, _msg, ctx) => {
      try {
        await ctx.resources.db!.query!({});
        self.send("result", { ok: true });
      } catch {
        self.send("result", { ok: false });
      }
    }, { name: "reader", capabilities: [readDb] });

    const result = new Promise<boolean>((resolve) => {
      reader.subscribe((m) => { if (m.msg === "result") resolve((m.data as { ok: boolean }).ok); });
    });
    reader.receive("go");

    expect(await result).toBe(true);
    await supervisor.shutdown();
  });
});

describe("README Data refs", () => {
  it("puts and gets a data ref with a cluster", async () => {
    const cluster = createCluster({
      name: "compute",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: "docs-cluster-secret-value" },
    });
    await cluster.ready();

    const supervisor = createSupervisor({ node: "node-a", cluster, maxActors: 32 });
    const put = await supervisor.data.put({ report: "..." });
    expect(put.isOk).toBe(true);
    if (put.isOk) {
      const value = await supervisor.data.get(put.value);
      expect(value.isOk).toBe(true);
      if (value.isOk) expect(value.value).toEqual({ report: "..." });
    }

    await supervisor.shutdown();
    await cluster.close();
  });
});

describe("README Scheduling", () => {
  it("runs a one-shot job and stops", async () => {
    const scheduler = createScheduler();
    let fired = false;

    scheduler.at(Date.now() + 15, () => { fired = true; });
    await wait(60);
    expect(fired).toBe(true);
    scheduler.stop();
  });
});

describe("README Persistence", () => {
  it("persists actor state through ctx.state", async () => {
    const store = createStore({ path: ":memory:" });
    const supervisor = createSupervisor({ node: "a", store, maxActors: 32 });

    const counter = supervisor.spawn(async (self, _msg, ctx) => {
      const current = await ctx.state.get("count");
      const next = (current.isOk && typeof current.value === "number" ? current.value : 0) + 1;
      await ctx.state.set("count", next);
      self.send("count", { value: next });
    }, { name: "counter" });

    const result = new Promise<unknown>((resolve) => {
      counter.subscribe((m) => { if (m.msg === "count") resolve((m.data as { value: unknown }).value); });
    });
    counter.receive("go");

    expect(await result).toBe(1);
    await supervisor.shutdown();
    store.close();
  });
});

// Reference type import to keep ActorRef used
export type { ActorRef };
