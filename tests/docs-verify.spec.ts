/**
 * Verifies that every code snippet in README.md and docs/*.md runs against the
 * real implementation. Snippets are adapted only where they reference
 * external context (db, pool, untrustedTransform, fragileComputation) or use
 * "@nilejs/future" (unresolvable in-repo) — API usage is kept verbatim.
 *
 * NOTE: slang-ts `matchAll` dispatches on primitives only and throws on
 * message objects. Docs dispatch messages with future's `match(msg, {...})`,
 * which reads the `msg` tag and passes the full message to the handler.
 * Every `_` arm explicitly handles unknown mail (log or error-reply).
 * Promise-adapter subscribers (test plumbing, not doc snippets) record
 * unknown mail to a `skipped` array instead of resolving.
 */

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { createSupervisor, createVm, match, matchAll } from "../index";
import type { ActorRef, Message } from "../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ============================================================================
// README — Featured Example
// ============================================================================

describe("README featured example", () => {
  it("runs the full actor write/read/release flow", async () => {
    const supervisor = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 5, boxSize: "1mb" },
      timeouts: { defaultLeaseMs: 5000 },
    });

    const actor = supervisor.spawn(async (self, msg, ctx) => {
      const input = (msg as { input: string }).input;
      self.emit("started", { input });

      // Heavy computation inlined — outer scope is not available to callbacks
      const result = await (async () => ({ text: input.toUpperCase() }))();
      const encoded = ctx.fmt.encode({ text: result.text });

      const writeResult = await ctx.write({
        msg: "done",
        type: "json",
        data: encoded,
        share: "owner",
      });

      if (writeResult.isOk) {
        self.emit("result", { handle: writeResult.value });
      }
    });

    const events: string[] = [];
    const skipped: string[] = [];
    actor.subscribe((msg) => {
      match(msg, {
        started: (m) => events.push(`started:${(m.data as { input: string }).input}`),
        done: (m) => {
          if (!m.handle) return;
          const reader = actor.read(m);
          if (reader) {
            events.push(`read:${JSON.stringify(reader.json() as { text: string })}`);
            actor.release(m.handle);
          }
        },
        _: (m) => skipped.push(m.msg),
      });
    });

    actor.receive({ input: "process me" });
    await wait(800);

    expect(events).toContain("started:process me");
    expect(events).toContain('read:{"text":"PROCESS ME"}');

    setTimeout(() => actor.terminate(), 3000);
    await supervisor.shutdown();
  });
});

// ============================================================================
// README — createVm example
// ============================================================================

describe("README createVm example", () => {
  it("runs the vm send/receive/close flow", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      ctx.match(msg as { msg: string; data?: unknown }, {
        transform: (m) => self.emit("result", { data: { safe: String(m.data) } }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const received = new Promise<{ msg: string; data?: unknown }>((resolve) => {
      vm.receive((m) => {
        match(m, {
          result: (r) => resolve(r as { msg: string; data?: unknown }),
          _: (r) => resolve(r as { msg: string; data?: unknown }),
        });
      });
      vm.send({ msg: "transform", data: "..." });
    });
    const m = await received;
    expect(m.msg).toBe("result");
    expect((m.data as { data: { safe: string } }).data.safe).toBe("...");

    await vm.close();
  });
});

// ============================================================================
// README — API Reference
// ============================================================================

describe("README API reference", () => {
  it("supervisor.spawn/createGroup/terminateActor/subscribe/shutdown/getDiagnostics", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
      strategy: "one-for-one",
      retry: { max: 3, backoff: "exponential" },
    });

    const actor = sup.spawn(async (self) => { self.emit("hi"); }, { name: "named", timeoutMs: 1000 });
    const group = sup.createGroup({ strategy: "one-for-one", retry: { max: 2, backoff: "exponential", delayMs: 50 } });

    const skipped: string[] = [];
    const m = await new Promise<Message>((resolve) => {
      sup.subscribe((msg) => {
        match(msg, {
          hi: (h) => resolve(h as Message),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive("go");
    });
    expect(m.msg).toBe("hi");
    expect(m.from).toEqual(actor.address);

    sup.terminateActor(actor.id);
    group.terminateAll();

    const diag = sup.getDiagnostics();
    if (diag.isOk) expect(typeof diag.value.activeActors).toBe("number");

    await sup.shutdown();
  });

  it("actor.receive/subscribe/terminate/getDiagnostics/link/monitor", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const a = sup.spawn(async (self, msg) => {
      match(msg as { msg: string }, {
        go: () => self.emit("pong"),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });
    const b = sup.spawn(async () => {});

    a.link(b);
    a.monitor(b);

    const skipped: string[] = [];
    const m = await new Promise<Message>((resolve) => {
      a.subscribe((msg) => {
        match(msg, {
          pong: (p) => resolve(p as Message),
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "go" });
    });
    expect(m.msg).toBe("pong");

    const diag = a.getDiagnostics();
    if (diag.isOk) expect(typeof diag.value.messageCount).toBe("number");

    a.terminate();
    await sup.shutdown();
  });

  it("matchAll boundary: primitives dispatch, Message objects throw (use match)", async () => {
    const hits: string[] = [];
    matchAll("progress", {
      progress: () => hits.push("progress"),
      _: () => hits.push("fallback"),
    });
    expect(hits).toEqual(["progress"]);

    expect(() =>
      matchAll({ msg: "progress" } as never, { progress: () => {}, _: () => {} })
    ).toThrow("Unsupported match all value type");
  });
});

// ============================================================================
// docs/shared-memory.md — read flow, write flows, fmt
// ============================================================================

describe("docs/shared-memory.md", () => {
  it("read flow: ctx.write in actor; actor.read/release on main", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 4, boxSize: 4096 },
      timeouts: { defaultLeaseMs: 3000 },
    });

    const writer = sup.spawn(async (self, msg, ctx) => {
      const data = ctx.fmt.encode({ hello: "world" });
      const r = await ctx.write({ msg: "payload", type: "json", data, share: "owner" });
      if (r.isErr) self.emit("write-err", { e: r.error });
    });

    const m = await new Promise<Message>((resolve) => {
      const skipped: string[] = [];
      writer.subscribe((msg) => {
        match(msg, {
          payload: (p) => resolve(p as Message),
          _: (u) => skipped.push(u.msg),
        });
      });
      writer.receive("go");
    });
    const reader = writer.read(m);
    expect(reader).not.toBeNull();
    const value = (reader!.json() as { hello: string }).hello;
    expect(value).toBe("world");
    writer.release(m.handle as never);

    await sup.shutdown();
  });

  it("fmt: alloc/encode/decode/from/json/string; cbor throws", async () => {
    const sup = createSupervisor({
      maxActors: 5,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const skipped: string[] = [];
    const results = new Promise<Record<string, unknown>>((resolve) => {
      const actor = sup.spawn(async (self, msg, ctx) => {
        const buf = ctx.fmt.alloc(1024);
        const u8 = ctx.fmt.alloc.u8(256);
        const i32 = ctx.fmt.alloc.i32(64);
        const f64 = ctx.fmt.alloc.f64(32);
        let cborErr: string | null = null;
        try { ctx.fmt.cbor.encode({ a: 1 }); } catch (e) { cborErr = String((e as Error).message); }

        self.emit("results", {
          bufTypes: [buf instanceof Uint8Array, u8 instanceof Uint8Array, i32 instanceof Int32Array, f64 instanceof Float64Array],
          encoded: ctx.fmt.decode(ctx.fmt.encode({ key: "value" })),
          fromStr: ctx.fmt.decode(ctx.fmt.from("hello")),
          fromObj: ctx.fmt.decode(ctx.fmt.from({ name: "kizz" })),
          json: ctx.fmt.json.decode(ctx.fmt.json.encode({ a: 1 })),
          str: ctx.fmt.string.decode(ctx.fmt.string.encode("hello")),
          cborErr,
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
    expect(r.cborErr).toMatch(/CBOR/);

    await sup.shutdown();
  });
});

// ============================================================================
// docs/architecture.md — isOk unwrap on ctx.write Result; match() on messages
// ============================================================================

describe("docs/architecture.md", () => {
  it("isOk unwrap on ctx.write Result; match() dispatches messages", async () => {
    const sup = createSupervisor({
      maxActors: 5,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const hit = await new Promise<string>((resolve) => {
      const actor = sup.spawn(async (self, msg, ctx) => {
        const data = ctx.fmt.encode({ n: 1 });
        const writeResult = await ctx.write({ msg: "r", type: "json", data });
        if (writeResult.isOk) {
          self.emit("outcome", { ok: `box:${writeResult.value.boxIndex}` });
        } else {
          self.emit("outcome", { err: writeResult.error });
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
  it("createGroup + group.spawn + terminateAll", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const pipeline = sup.createGroup({
      strategy: "one-for-one",
      retry: { max: 5, backoff: "exponential", delayMs: 100 },
    });
    const actor = pipeline.spawn(async () => {}, { name: "stage-1" });
    expect(typeof actor.id).toBe("string");
    pipeline.terminateAll();
    await sup.shutdown();
  });

  it("DOWN message delivered to monitoring actor's subscribers with address + reason", async () => {
    const sup = createSupervisor({
      maxActors: 10,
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
          DOWN: (d) => resolve(d as Message),
          _: (u) => skipped.push(u.msg),
        });
      });
      victim.terminate();
    });
    expect((m.data as { address: { node: string; actor: string }; reason: string }).address).toEqual(victim.address);
    expect(typeof (m.data as { reason: string }).reason).toBe("string");
    await sup.shutdown();
  });

  it("ctx.spawn child actor: receive works; subscribe/read throw", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const report = new Promise<{ childId: string; subResult: string; readResult: string }>((resolve) => {
      // Worker parent: ctx.spawn returns the restricted child ref (subscribe/read throw).
      // A local parent would get a full ActorRef instead — different ref contract.
      const parent = sup.spawn(async (self, msg, ctx) => {
        ctx.match(msg as { msg: string }, {
          spawn: async () => {
            const child = await ctx.spawn(async (selfChild, msgChild, ctxChild) => {
              ctxChild.match(msgChild as { msg: string; value: number }, {
                task: (t) => selfChild.emit("done", { value: t.value * 2 }),
                _: (u) => selfChild.emit("error", { reason: `unknown message: ${u.msg}` }),
              });
            });
            child.receive({ msg: "task", value: 42 });
            let subResult = "no-throw";
            try { child.subscribe(() => {}); } catch { subResult = "threw"; }
            let readResult = "no-throw";
            try { child.read({} as Message); } catch { readResult = "threw"; }
            self.emit("report", { childId: child.id, subResult, readResult });
          },
          _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
        });
      }, { mode: "worker" });
      const skipped: string[] = [];
      parent.subscribe((msg) => {
        match(msg, {
          report: (r) => resolve(r.data as { childId: string; subResult: string; readResult: string }),
          _: (u) => skipped.push(u.msg),
        });
      });
      parent.receive({ msg: "spawn" });
    });

    const [r, childDone] = await Promise.all([
      report,
      new Promise<Message>((resolve) => {
        const skipped: string[] = [];
        sup.subscribe((msg) => {
          match(msg, {
            done: (d) => resolve(d as Message),
            _: (u) => skipped.push(u.msg),
          });
        });
      }),
    ]);

    expect(r.childId).toMatch(/^actor-/);
    expect(r.subResult).toBe("threw");
    expect(r.readResult).toBe("threw");
    // child.receive delivered — child callback ran with the message
    expect((childDone.data as { value: number }).value).toBe(84);

    await sup.shutdown();
  });

  it("termination: actor.terminate / ctx.terminate / supervisor.terminateActor", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const a = sup.spawn(async () => {});
    const b = sup.spawn(async (self, msg, ctx) => { ctx.terminate(); });
    const c = sup.spawn(async () => {});
    a.terminate();
    sup.terminateActor(c.id);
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
      query: async (args: unknown) => [{ id: 1 }],
      close: async () => { db.closeCount++; },
    };

    const sup = createSupervisor({
      maxActors: 5,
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
      const actor = sup.spawn(async (self, msg, ctx) => {
        const db = ctx.resources.database as unknown as { query: (args: { sql: string }) => Promise<unknown> };
        const r = await db.query({ sql: "SELECT 1" });
        self.emit("result", { rows: r });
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
      maxActors: 5,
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
    const actor = sup.spawn(async (self) => { self.emit("hi"); });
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
      maxActors: 5,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });
    const writer = sup.spawn(async (self, msg, ctx) => {
      const r = await ctx.write({ msg: "owned", type: "json", data: ctx.fmt.encode({ x: 1 }), share: "owner" });
      if (r.isErr) self.emit("write-err", { e: r.error });
    });
    const m = await new Promise<Message>((resolve) => {
      const skipped: string[] = [];
      writer.subscribe((msg) => {
        match(msg, {
          owned: (o) => resolve(o as Message),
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
// README — Modes section: local actor with genuine outer-scope reference
// ============================================================================

describe("README Modes", () => {
  it("local actor closes over outer scope (object, not inlined const)", async () => {
    const supervisor = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 5, boxSize: "1mb" },
      timeouts: { defaultLeaseMs: 5000 },
    });

    const config = { prefix: "hello", suffix: "!" };
    const greeter = supervisor.spawn((self, msg) => {
      match(msg as { msg: string; data?: string }, {
        greet: (m) => self.emit("greeted", { text: `${config.prefix} ${m.data}${config.suffix}` }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const text = await new Promise<string>((resolve) => {
      const skipped: string[] = [];
      greeter.subscribe((msg) => {
        match(msg, {
          greeted: (m) => resolve((m.data as { text: string }).text),
          _: (u) => skipped.push(u.msg),
        });
      });
      greeter.receive({ msg: "greet", data: "world" });
    });
    expect(text).toBe("hello world!");
    expect(config.prefix).toBe("hello");

    await supervisor.shutdown();
  });
});

// ============================================================================
// README — Tasks section: ctx.task settle envelope + abortTask
// ============================================================================

describe("README Tasks", () => {
  it("task settles with envelope; abortTask cancels; failure keeps actor alive", async () => {
    const supervisor = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
    });
    const agent = supervisor.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data?: { url?: string; name?: string } }, {
        research: (m) => {
          ctx.task("deep-dive", async (signal) => {
            if (signal.aborted) return "aborted";
            return `paper:${m.data?.url ?? "unknown"}`;
          }, { timeout: 30_000, retry: 2 });
        },
        cancel: (m) => self.emit("abort-result", { value: ctx.abortTask(m.data?.name ?? "") }),
        fail: () => {
          ctx.task("bad", async () => { throw new Error("nope"); });
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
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
      agent.receive({ msg: "research", data: { url: "https://example.com/p" } });
    });
    expect(settled).toMatchObject({ name: "deep-dive", ok: true, value: "paper:https://example.com/p" });

    // abortTask on unknown name → false, reported via message (no throw)
    const abortResult = await new Promise<boolean>((resolve) => {
      const skipped: string[] = [];
      agent.subscribe((msg) => {
        match(msg, {
          "abort-result": (m) => resolve((m.data as { value: boolean }).value),
          _: (u) => skipped.push(u.msg),
        });
      });
      agent.receive({ msg: "cancel", data: { name: "missing" } });
    });
    expect(abortResult).toBe(false);

    // failure arrives as envelope; actor still alive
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
      agent.receive({ msg: "fail" });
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
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const greeter = supervisor.spawn((self, msg) => {
      match(msg as Message, {
        greet: (m) => self.emit("greeted", { text: (m.data as { text: string }).text }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "greeter" });

    expect(greeter.address).toEqual({ node: supervisor.node, actor: "greeter" });

    const greeted = new Promise<Message>((resolve) => {
      greeter.subscribe((m) => { if (m.msg === "greeted") resolve(m); });
    });

    const result = await supervisor.send(greeter.address, "greet", { text: "hi" });
    expect(result.isOk).toBe(true);
    expect((await greeted).data).toEqual({ text: "hi" });

    const foreign = await supervisor.send({ node: "other-node", actor: "greeter" }, "greet");
    expect(foreign.isErr).toBe(true);
    if (foreign.isErr) {
      expect(foreign.error).toBe("cluster_mismatch");
      expect(foreign.raw?.message).toContain("local-only");
    }

    await supervisor.shutdown();
  });
});

// Reference type import to keep ActorRef used
export type { ActorRef };
