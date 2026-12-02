/**
 * DX ergonomics tests: immediate Result acks, slang-aligned categories,
 * reactive request/response over messaging, ctx.write auto-encoding, and ctx.use auto-release.
 */

import { describe, expect, it } from "bun:test";
import { createSupervisor, match } from "../../index";
import type { Message } from "../../index";

describe("DX ergonomics & reactive messaging", () => {
  it("returns immediate FutureResult acks with human .error and UPPER_SNAKE .category", async () => {
    const sup = createSupervisor({ node: "n1" });
    const worker = sup.spawn((self, msg) => {
      match(msg, {
        ping: () => self.send("pong", { ok: true }),
        _: () => {},
      });
    }, { name: "worker" });

    const okAck = worker.receive("ping");
    expect(okAck.isOk).toBe(true);

    worker.stop();
    const stoppedAck = worker.receive("ping");
    expect(stoppedAck.isErr).toBe(true);
    if (stoppedAck.isErr) {
      expect(stoppedAck.category).toBe("ACTOR_STOPPED");
      expect(stoppedAck.error.length).toBeGreaterThan(0);
    }

    const missing = await sup.send("ping", {}, { to: { node: "n1", actor: "ghost" } });
    expect(missing.isErr).toBe(true);
    if (missing.isErr) {
      expect(missing.category).toBe("UNKNOWN_ADDRESS");
      expect(missing.error).toContain("ghost");
    }

    await sup.shutdown();
  });

  it("supports reactive round-trip via ctx.send(..., { to: msg.from })", async () => {
    const sup = createSupervisor({ node: "n1" });

    const responder = sup.spawn(async (_self, msg, ctx) => {
      await ctx.match(msg, {
        double: async (m) => {
          const n = (m.data as { n: number }).n;
          await ctx.send("doubled", { value: n * 2 }, { to: m.from });
        },
        _: () => {},
      });
    }, { name: "responder" });

    const caller = sup.spawn(async (self, msg, ctx) => {
      await ctx.match(msg, {
        start: async (m) => {
          const ack = await ctx.send("double", { n: 21 }, { to: (m.data as { target: typeof responder.address }).target });
          if (ack.isErr) self.send("failed", { error: ack.error });
        },
        doubled: (m) => self.send("done", m.data),
        _: () => {},
      });
    }, { name: "caller" });

    const done = new Promise<Message>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "done") resolve(m); });
    });
    caller.receive("start", { target: responder.address });

    const msg = await done;
    expect(msg.data).toEqual({ value: 42 });
    await sup.shutdown();
  });

  it("ctx.write auto-encodes JSON/string/Uint8Array and actor.use auto-releases the box", async () => {
    const sup = createSupervisor({
      memory: { poolSize: 1, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
    });

    const writer = sup.spawn(async (self, msg, ctx) => {
      await ctx.match(msg, {
        json: async () => { await ctx.write("box", { count: 9 }); },
        text: async () => { await ctx.write("box", "hello world"); },
        bytes: async () => { await ctx.write("box", new Uint8Array([1, 2, 3])); },
        _: () => self.send("err"),
      });
    });

    const nextBox = (): Promise<Message> => new Promise((resolve) => {
      const unsub = writer.subscribe((m) => {
        if (m.msg === "box" && m.handle) {
          unsub();
          resolve(m);
        }
      });
    });

    // 1. JSON auto-encoded & released via use()
    let pending = nextBox();
    writer.receive("json");
    let box = await pending;
    const jsonVal = writer.use(box, (r) => r.json());
    expect(jsonVal.isOk).toBe(true);
    if (jsonVal.isOk) expect(jsonVal.value).toEqual({ count: 9 });

    // 2. String auto-encoded — proves poolSize: 1 box was released by use()!
    pending = nextBox();
    writer.receive("text");
    box = await pending;
    const textVal = writer.use(box, (r) => r.string());
    expect(textVal.isOk).toBe(true);
    if (textVal.isOk) expect(textVal.value).toBe("hello world");

    // 3. Throwing inside use() still releases the box cleanly and returns Err
    pending = nextBox();
    writer.receive("bytes");
    box = await pending;
    const thrown = writer.use(box, () => { throw new Error("parse boom"); });
    expect(thrown.isErr).toBe(true);
    expect(thrown.category).toBe("INVALID_INPUT");

    // Pool of size 1 is free again after throw!
    pending = nextBox();
    writer.receive("text");
    box = await pending;
    expect(writer.use(box, (r) => r.string()).unwrap().else("")).toBe("hello world");

    await sup.shutdown();
  });
});
