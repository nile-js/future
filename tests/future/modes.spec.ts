/**
 * Actor modes: local (default, in-process with lexical scope) vs worker
 * (isolated thread). Remote throws until Phase 4.
 */

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { createSupervisor, match } from "../../index";
import type { Message } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

function createSup() {
  return createSupervisor({
    maxActors: 20,
    memory: { poolSize: 4, boxSize: 1024 },
    timeouts: { defaultLeaseMs: 5000 },
  });
}

describe("actor modes", () => {
  it("local is the default and retains lexical scope", async () => {
    const sup = createSup();
    const prefix = "hello";
    const a = sup.spawn((self, msg) => {
      match(msg as { msg: string; data?: string }, {
        greet: (m) => self.emit("greeted", { text: `${prefix} ${m.data}` }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const text = await new Promise<string>((resolve) => {
      const skipped: string[] = [];
      a.subscribe((msg) => {
        match(msg, {
          greeted: (m) => resolve((m.data as { text: string }).text),
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "greet", data: "world" });
    });
    expect(text).toBe("hello world");
    await sup.shutdown();
  });

  it("mode: worker serializes the callback (no outer scope)", async () => {
    const sup = createSup();
    // NOTE: `let` (not `const` — Bun inlines const primitives into fn source)
    let secret = "s3cret";
    const b = sup.spawn((self, msg) => {
      match(msg as { msg: string }, {
        // `secret` stays a free variable → ReferenceError in the worker
        go: () => self.emit("result", { value: `${secret}-leaked` }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    }, { mode: "worker" });

    // No result ever arrives — the worker dies on ReferenceError instead.
    // Bounded poll: worker spawn + INIT round trip is slow under load.
    b.receive({ msg: "go" });
    let gone = false;
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      if (b.getDiagnostics().isErr) { gone = true; break; }
      await wait(100);
    }
    expect(gone).toBe(true);
    await sup.shutdown();
  });

  it("mode: remote throws not-implemented", () => {
    const sup = createSup();
    expect(() => sup.spawn(async () => {}, { mode: "remote" })).toThrow(
      "remote mode not implemented"
    );
  });

  it("unknown mode strings throw", () => {
    const sup = createSup();
    expect(() => sup.spawn(async () => {}, { mode: "quantum" as never })).toThrow(
      "Unknown actor mode"
    );
  });

  it("local actors support link/monitor/DOWN/terminate", async () => {
    const sup = createSup();
    const victim = sup.spawn(() => {});
    const watcher = sup.spawn(() => {});
    watcher.monitor(victim);

    const down = new Promise<Message>((resolve) => {
      const skipped: string[] = [];
      watcher.subscribe((msg) => {
        match(msg, {
          DOWN: (d) => resolve(d as Message),
          _: (u) => skipped.push(u.msg),
        });
      });
    });
    victim.terminate();
    const m = await down;
    expect((m.data as { address: { node: string; actor: string } }).address).toEqual(victim.address);
    await sup.shutdown();
  });

  it("local actor throw terminates via the error path (no fault boundary)", async () => {
    const sup = createSup();
    const a = sup.spawn(() => {
      throw new Error("boom");
    });
    const id = a.id;
    a.receive("go");
    await wait(300);
    const diag = a.getDiagnostics();
    expect(diag.isErr).toBe(true);
    expect(id.startsWith("actor-")).toBe(true);
    await sup.shutdown();
  });

  it("group auto-restart respawns local actors (mode rides in stored config)", async () => {
    const sup = createSup();
    const group = sup.createGroup({
      strategy: "one-for-one",
      retry: { max: 2, backoff: "exponential", delayMs: 50 },
    });
    const tag = "closure-tag";
    const actor = group.spawn((self, msg) => {
      match(msg as { msg: string }, {
        work: () => self.emit("did-work", { tag }),
        boom: () => { throw new Error("restart me"); },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    // Closure works on first run
    const seen = await new Promise<string>((resolve) => {
      const skipped: string[] = [];
      actor.subscribe((msg) => {
        match(msg, {
          "did-work": (m) => resolve((m.data as { tag: string }).tag),
          _: (u) => skipped.push(u.msg),
        });
      });
      actor.receive({ msg: "work" });
    });
    expect(seen).toBe("closure-tag");

    // Failure with reason triggers group respawn of the same (local) callback
    actor.receive({ msg: "boom" });
    await wait(1500);
    const diag = sup.getDiagnostics();
    expect(diag.isOk).toBe(true);
    if (diag.isOk) expect(diag.value.activeActors).toBe(1);

    group.terminateAll();
    await sup.shutdown();
  });

  it("local Tier-2 write/read/release round-trips through the shared pool", async () => {
    const sup = createSup();
    const c = sup.spawn(async (self, msg, ctx) => {
      const data = ctx.fmt.encode({ n: 7 });
      const r = await ctx.write({ msg: "payload", type: "json", data, share: "owner" });
      if (r.isErr) self.emit("write-err", { e: r.error });
    });

    const n = await new Promise<number>((resolve) => {
      const skipped: string[] = [];
      c.subscribe((msg) => {
        match(msg, {
          payload: (m) => {
            const reader = c.read(m);
            const value = (reader?.json() as { n: number }).n;
            if (m.handle) c.release(m.handle);
            resolve(value);
          },
          _: (u) => skipped.push(u.msg),
        });
      });
      c.receive("go");
    });
    expect(n).toBe(7);
    await sup.shutdown();
  });

  it("local ctx.resources calls main-thread services directly", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
      resources: {
        math: {
          double: {
            input: z.object({ n: z.number() }),
            output: z.array(z.unknown()),
            handler: async (args) => [(args as { n: number }).n * 2],
          },
        },
      },
    });
    const a = sup.spawn(async (self, msg, ctx) => {
      const math = ctx.resources.math as unknown as { double: (args: { n: number }) => Promise<unknown> };
      const r = await math.double({ n: 21 });
      self.emit("result", { value: r });
    });
    const value = await new Promise<unknown>((resolve) => {
      const skipped: string[] = [];
      a.subscribe((msg) => {
        match(msg, {
          result: (m) => resolve((m.data as { value: unknown }).value),
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive("go");
    });
    expect(value).toEqual([42]);
    await sup.shutdown();
  });

  it("delivery is async: send() returns before the callback runs", async () => {
    const sup = createSup();
    const order: string[] = [];
    const a = sup.spawn(() => {
      order.push("callback");
    });
    a.receive("go");
    order.push("after-receive");
    await wait(200);
    expect(order).toEqual(["after-receive", "callback"]);
    await sup.shutdown();
  });
});
