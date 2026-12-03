import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { createSupervisor, match } from "../../index";
import type { Message } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

function createSup() {
  return createSupervisor({
    maxActors: 32,
    memory: { poolSize: 4, boxSize: 1024 },
    timeouts: { defaultLeaseMs: 5000 },
  });
}

describe("actor execution", () => {
  it("is a worker by default and serializes the body", async () => {
    const sup = createSup();
    let secret = "s3cret";
    const a = sup.spawn((self, msg) => {
      match(msg, {
        go: () => self.send("result", { value: `${secret}-leaked` }),
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    a.receive("go");
    let gone = false;
    const deadline = Date.now() + 10000;
    while (Date.now() < deadline) {
      if (a.getDiagnostics().isErr) { gone = true; break; }
      await wait(100);
    }
    expect(gone).toBe(true);
    await sup.shutdown();
  });

  it("supports link/monitor/DOWN/stop", async () => {
    const sup = createSup();
    const victim = sup.spawn(() => {});
    const watcher = sup.spawn(() => {});
    watcher.monitor(victim);

    const down = new Promise<Message>((resolve) => {
      watcher.on("msg", (msg) => {
        if (msg.msg === "DOWN") resolve(msg);
      });
    });
    victim.stop();
    const m = await down;
    expect((m.data as { address: { node: string; actor: string } }).address).toEqual(victim.address);
    await sup.shutdown();
  });

  it("a throw stops the actor and frees the worker", async () => {
    const sup = createSup();
    const a = sup.spawn(() => {
      throw new Error("boom");
    });
    a.receive("go");
    await wait(300);
    expect(a.getDiagnostics().isErr).toBe(true);
    await sup.shutdown();
  });

  it("group auto-restart respawns a worker actor", async () => {
    const sup = createSup();
    const group = sup.createGroup({
      strategy: "one-for-one",
      retry: { max: 2, backoff: "exponential", delayMs: 50 },
    });
    const actor = group.spawn((self, msg) => {
      match(msg, {
        work: (m) => self.send("did-work", { tag: (m.data as { tag?: string })?.tag }),
        boom: () => { throw new Error("restart me"); },
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const seen = new Promise<string>((resolve) => {
      actor.on("msg", (msg) => {
        if (msg.msg === "did-work") resolve((msg.data as { tag: string }).tag);
      });
    });
    actor.receive("work", { tag: "worker-tag" });
    expect(await seen).toBe("worker-tag");

    actor.receive("boom");
    await wait(1500);
    const diag = sup.getDiagnostics();
    expect(diag.isOk).toBe(true);
    if (diag.isOk) expect(diag.value.activeActors).toBe(1);

    group.stopAll();
    await sup.shutdown();
  });

  it("Tier-2 write/use round-trips through the shared pool with auto-encoding and auto-release", async () => {
    const sup = createSup();
    const c = sup.spawn(async (self, _msg, ctx) => {
      const r = await ctx.write("payload", { n: 7 });
      if (r.isErr) self.send("write-err", { e: r.error });
    });

    const n = await new Promise<number>((resolve) => {
      c.on("msg", (msg) => {
        if (msg.msg !== "payload") return;
        const read = c.use(msg, (reader) => (reader.json() as { n: number }).n);
        if (read.isOk) resolve(read.value);
      });
      c.receive("go");
    });
    expect(n).toBe(7);
    await sup.shutdown();
  });

  it("ctx.resources calls main-thread services", async () => {
    const sup = createSupervisor({
      maxActors: 32,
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
    const a = sup.spawn(async (self, _msg, ctx) => {
      const math = ctx.resources.math as unknown as { double: (args: { n: number }) => Promise<unknown> };
      const r = await math.double({ n: 21 });
      self.send("result", { value: r });
    });
    const value = await new Promise<unknown>((resolve) => {
      a.on("msg", (msg) => {
        if (msg.msg === "result") resolve((msg.data as { value: unknown }).value);
      });
      a.receive("go");
    });
    expect(value).toEqual([42]);
    await sup.shutdown();
  });

  it("delivery is async: receive() returns Ok immediately before the actor runs", async () => {
    const sup = createSup();
    let delivered = false;
    const a = sup.spawn((self) => {
      self.send("ran", {});
    });
    a.on("msg", (msg) => {
      if (msg.msg === "ran") delivered = true;
    });
    const ack = a.receive("go");
    expect(ack.isOk).toBe(true);
    expect(delivered).toBe(false);
    await wait(300);
    expect(delivered).toBe(true);
    await sup.shutdown();
  });
});
