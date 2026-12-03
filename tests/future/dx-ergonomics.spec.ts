/**
 * DX ergonomics tests: immediate Result acks, slang-aligned categories,
 * reactive request/response over messaging, ctx.write auto-encoding, and ctx.use auto-release.
 */

import { describe, expect, it } from "bun:test";
import { createSignal, createSupervisor, createVm, match } from "../../index";
import type { ActorAddress, Message } from "../../index";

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
      caller.on("msg", (m) => { if (m.msg === "done") resolve(m); });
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
      const unsub = writer.on("msg", (m) => {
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

  it("Tier 2 box reuse with shorter payload never leaks trailing bytes from previous write", async () => {
    const sup = createSupervisor({ memory: { poolSize: 1, boxSize: 1024 } });
    const writer = sup.spawn(async (_self, msg, ctx) => {
      await ctx.write("payload", msg.data, { share: "owner" });
    });

    const nextBox = (): Promise<Message> => new Promise((resolve) => {
      const unsub = writer.on("msg", (m) => {
        if (m.msg === "payload" && m.handle) {
          unsub();
          resolve(m);
        }
      });
    });

    // Write a long JSON object first
    let p = nextBox();
    writer.receive("go", { longKey: "x".repeat(400) });
    const first = await p;
    expect(writer.use(first, (r) => (r.json() as { longKey: string }).longKey.length).unwrap().else(0)).toBe(400);

    // Reuse the EXACT same single box for a short JSON object — byteLength prevents trailing garbage!
    p = nextBox();
    writer.receive("go", { a: 1 });
    const second = await p;
    expect(second.handle?.byteLength).toBe(7);
    expect(writer.use(second, (r) => r.json()).unwrap().else(null)).toEqual({ a: 1 });

    // Reuse for exact-length binary view via raw() and safe copy via binary()
    p = nextBox();
    writer.receive("go", new Uint8Array([9, 8, 7]));
    const third = await p;
    expect(third.handle?.byteLength).toBe(3);
    const binLen = writer.use(third, (r) => ({ rawLen: r.raw().byteLength, copy: [...r.binary()] }));
    expect(binLen.isOk).toBe(true);
    if (binLen.isOk) expect(binLen.value).toEqual({ rawLen: 3, copy: [9, 8, 7] });

    await sup.shutdown();
  });

  it("callback validator blocks Bun global, indirect require/eval, and .constructor escapes", async () => {
    const sup = createSupervisor({ maxActors: 16 });
    const expectBlocked = async (fn: () => void): Promise<void> => {
      const a = sup.spawn(fn);
      a.receive("go");
      await new Promise((r) => setTimeout(r, 250));
      expect(a.getDiagnostics().isErr).toBe(true);
    };

    await expectBlocked(() => { console.log(Bun.version); });
    await expectBlocked(() => { const fn = (() => {}).constructor("return 1"); console.log(fn); });
    await expectBlocked(() => { const r = require; console.log(r); });
    await expectBlocked(() => { const e = (0, eval)("1"); console.log(e); });

    await sup.shutdown();
  });

  it("re-exports slang-ts and unified match under the /fp subpath", async () => {
    type AlertPayload = { readonly id: number };
    const fp = await import("../../src/fp");
    expect(fp.match(fp.Ok(7), { Ok: (v) => v.value * 2, Err: () => 0 })).toBe(14);
    expect(fp.match(fp.option("ready"), { Some: (s) => s.value, None: () => "" })).toBe("ready");
    expect(
      fp.match({ msg: "emails.alert", data: { id: 1 } satisfies AlertPayload }, {
        "emails.alert": (m) => (m.data as AlertPayload).id,
        _: () => -1,
      }),
    ).toBe(1);
    expect(typeof fp.safeTry).toBe("function");
    expect(typeof fp.matchAll).toBe("function");
    expect(typeof fp.println).toBe("function");
    expect(typeof fp.superPromise).toBe("function");
    expect(typeof fp.superRunner).toBe("function");
  });

  it("actor.receive({ timeout }) succeeds on fast work and stops hung actors with SEND_TIMEOUT", async () => {
    const sup = createSupervisor();
    const fast = sup.spawn((self, msg) => {
      if (msg.msg === "ping") self.send("pong");
    });

    const received: string[] = [];
    fast.on("msg", (m) => received.push(m.msg));

    const fastAck = await fast.receive("ping", undefined, { timeout: 2000 });
    expect(fastAck.isOk).toBe(true);
    expect(received).toContain("pong");

    const hung = sup.spawn(() => {
      while (true) {
        // Intentional infinite loop to verify watchdog termination
      }
    });

    const startedAt = performance.now();
    const hungAck = await hung.receive("parse", { input: "bad" }, { timeout: 150 });
    const elapsedMs = performance.now() - startedAt;

    expect(hungAck.isErr).toBe(true);
    expect(hungAck.category).toBe("SEND_TIMEOUT");
    expect(elapsedMs).toBeLessThan(1500);
    // Hung actor was stopped automatically by the timeout watchdog
    expect(hung.getDiagnostics().isErr).toBe(true);

    await sup.shutdown();
  });

  it("actor.receive supports defer and delay policies without manual setTimeout", async () => {
    const sup = createSupervisor();
    const worker = sup.spawn((self, msg) => {
      if (msg.msg === "jobs.start") self.send("jobs.started", msg.data);
    });

    const events: string[] = [];
    const arrived = new Promise<void>((resolve) => {
      worker.on("msg", (m) => {
        events.push(m.msg);
        if (m.msg === "jobs.started") resolve();
      });
    });

    const ready = createSignal();
    const pending = worker.receive("jobs.start", { id: 1 }, { defer: ready, delay: 40 });

    await new Promise((r) => setTimeout(r, 30));
    expect(events).toHaveLength(0);

    ready.fire();
    const ack = await pending;
    expect(ack.isOk).toBe(true);

    await arrived;
    expect(events).toEqual(["jobs.started"]);

    await sup.shutdown();
  });

  it("supervisor.send retries delivery until a named actor is available", async () => {
    const sup = createSupervisor({ node: "retry-node" });
    const futureAddress: ActorAddress = { node: "retry-node", actor: "mailer" };

    // Spawn the named actor shortly after the send begins retrying
    const delayedSpawn = new Promise<void>((resolve) => {
      setTimeout(() => {
        sup.spawn((self, msg) => {
          if (msg.msg === "emails.alert") self.send("emails.sent", msg.data);
        }, { name: "mailer" });
        resolve();
      }, 60);
    });

    const ack = await sup.send("emails.alert", { to: "ops@acme.dev" }, {
      to: futureAddress,
      retry: 5,
      delay: 40,
    });
    await delayedSpawn;

    expect(ack.isOk).toBe(true);
    await sup.shutdown();
  });

  it("vm.receive({ timeout }) succeeds on fast work and stops hung VM subprocesses", async () => {
    const fastVm = createVm((self, msg) => {
      if (msg.msg === "ping") self.send("pong");
    });
    const okAck = await fastVm.receive("ping", undefined, { timeout: 2000 });
    expect(okAck.isOk).toBe(true);
    await fastVm.stop();

    const hungVm = createVm(() => {
      while (true) {
        // Intentional hang
      }
    });
    const timedOut = await hungVm.receive("run", undefined, { timeout: 150 });
    expect(timedOut.isErr).toBe(true);
    expect(timedOut.category).toBe("SEND_TIMEOUT");
    // Subprocess is stopped after timeout
    const afterStop = hungVm.receive("run");
    expect(afterStop.isErr).toBe(true);
    expect(afterStop.category).toBe("ISOLATE_CLOSED");
  });

  it("rejects invalid SendPolicy values with INVALID_INPUT", async () => {
    const sup = createSupervisor();
    const worker = sup.spawn(() => {});

    const badTimeout = await worker.receive("ping", undefined, { timeout: -10 });
    expect(badTimeout.isErr).toBe(true);
    expect(badTimeout.category).toBe("INVALID_INPUT");

    const badRetry = await worker.receive("ping", undefined, { retry: -1 });
    expect(badRetry.isErr).toBe(true);
    expect(badRetry.category).toBe("INVALID_INPUT");

    const badDelay = await worker.receive("ping", undefined, { delay: -5 });
    expect(badDelay.isErr).toBe(true);
    expect(badDelay.category).toBe("INVALID_INPUT");

    await sup.shutdown();
  });

  it("emits start, msg, error, and exit lifecycle events on actor.on() and supervisor.on()", async () => {
    const sup = createSupervisor({ node: "events-node" });
    const seenSupervisorEvents: string[] = [];
    const seenActorEvents: string[] = [];

    sup.on("start", (ev) => seenSupervisorEvents.push(`start:${ev.address.actor}`));
    sup.on("msg", (m) => seenSupervisorEvents.push(`msg:${m.msg}`));
    sup.on("error", (ev) => seenSupervisorEvents.push(`error:${ev.address.actor}:${ev.error}`));
    sup.on("exit", (ev) => seenSupervisorEvents.push(`exit:${ev.address.actor}`));

    const worker = sup.spawn((self, msg) => {
      match(msg, {
        ping: () => self.send("pong", { ok: true }),
        boom: () => { throw new Error("kaboom"); },
        _: () => {},
      });
    }, { name: "worker" });

    worker.on("start", () => seenActorEvents.push("start"));
    worker.on("msg", (m) => seenActorEvents.push(`msg:${m.msg}`));
    worker.on("error", (ev) => seenActorEvents.push(`error:${ev.error}`));
    worker.on("exit", (ev) => seenActorEvents.push(`exit:${ev.reason}`));

    await worker.receive("ping", undefined, { timeout: 2000 });
    await new Promise((r) => setTimeout(r, 40));

    // Late start listener still replays via microtask while actor is live
    let lateStartFired = false;
    worker.on("start", () => { lateStartFired = true; });
    await new Promise((r) => setTimeout(r, 20));
    expect(lateStartFired).toBe(true);

    // Trigger handler error -> emits error then exit
    worker.receive("boom");
    await new Promise((r) => setTimeout(r, 150));

    expect(seenActorEvents).toContain("start");
    expect(seenActorEvents).toContain("msg:pong");
    expect(seenActorEvents.some((e) => e.startsWith("error:") && e.includes("kaboom"))).toBe(true);
    expect(seenActorEvents.some((e) => e.startsWith("exit:"))).toBe(true);
    expect(seenSupervisorEvents).toContain("start:worker");
    expect(seenSupervisorEvents).toContain("msg:pong");
    expect(seenSupervisorEvents.some((e) => e.startsWith("error:worker:"))).toBe(true);
    expect(seenSupervisorEvents).toContain("exit:worker");

    await sup.shutdown();
  });

  it("supports self.receive() for internal loopback and self.send(..., { to }) for directed delivery", async () => {
    type StepData = { readonly count: number };
    const sup = createSupervisor({ node: "self-node" });

    const collector = sup.spawn((self, msg) => {
      if (msg.msg === "final") self.send("collected", msg.data);
    }, { name: "collector" });

    const stepper = sup.spawn(async (self, msg) => {
      await match(msg, {
        start: () => {
          self.receive("step", { count: 1 } satisfies StepData);
        },
        step: async (m) => {
          const { count } = m.data as StepData;
          if (count < 3) {
            self.receive("step", { count: count + 1 } satisfies StepData);
          } else {
            await self.send("final", { count } satisfies StepData, { to: { node: "self-node", actor: "collector" } });
          }
        },
        _: () => {},
      });
    }, { name: "stepper" });

    const collected = new Promise<StepData>((resolve) => {
      collector.on("msg", (m) => {
        if (m.msg === "collected") resolve(m.data as StepData);
      });
    });

    stepper.receive("start");
    expect(await collected).toEqual({ count: 3 });

    await sup.shutdown();
  });

  it("emits start, msg, and exit events on vm.on() and supports self.receive() inside VM", async () => {
    const events: string[] = [];
    const vm = createVm((self, msg) => {
      if (msg.msg === "go") self.receive("inner", { step: 2 });
      if (msg.msg === "inner") self.send("done", msg.data);
    });

    vm.on("start", () => events.push("start"));
    const done = new Promise<void>((resolve) => {
      vm.on("msg", (m) => {
        events.push(`msg:${m.msg}`);
        if (m.msg === "done") resolve();
      });
    });
    vm.on("exit", (ev) => events.push(`exit:${ev.reason}`));

    vm.receive("go");
    await done;
    await vm.stop();

    expect(events).toContain("start");
    expect(events).toContain("msg:done");
    expect(events).toContain("exit:stopped");
  });
});
