import { describe, expect, it, vi } from "bun:test";
import { createVm } from "../../src/future/vm";
import { createSupervisor } from "../../src/future/supervisor";
import type { VmMessage } from "../../src/future/types";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("createVm", () => {
  it("runs the callback in a subprocess and delivers messages both ways", async () => {
    const vm = createVm(async (self, msg) => {
      const input = msg.data as { input: string };
      self.send("echo", { text: input.input });
    });

    const received = await new Promise<VmMessage>((resolve) => {
      vm.subscribe((m) => {
        if (m.msg === "echo") resolve(m);
      });
      const ack = vm.receive("say", { input: "hello vm" });
      expect(ack.isOk).toBe(true);
    });

    expect(received.msg).toBe("echo");
    expect((received.data as { text: string }).text).toBe("hello vm");
    expect(received.from).toBe(vm.id);

    await vm.stop();
  });

  it("supports pattern matching inside the callback", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      ctx.match(msg, {
        double: (m) => self.send("result", { value: (m.data as { value: number }).value * 2 }),
        _: (m) => self.send("unknown", { received: m.msg }),
      });
    });

    const results: string[] = [];
    const unsub = vm.subscribe((m) => {
      results.push(`${m.msg}:${JSON.stringify(m.data)}`);
    });

    vm.receive("double", { value: 21 });
    vm.receive("whatever");
    await wait(200);
    unsub();

    expect(results).toContain('result:{"value":42}');
    expect(results).toContain('unknown:{"received":"whatever"}');

    await vm.stop();
  });

  it("vm.receive delivers to the callback; async callbacks are awaited", async () => {
    const vm = createVm(async (self, msg) => {
      if (msg.msg === "slow") {
        await new Promise((r) => setTimeout(r, 50));
        self.send("slow-done", { ok: true });
      }
    });

    const done = await new Promise<VmMessage>((resolve) => {
      vm.subscribe((m) => {
        if (m.msg === "slow-done") resolve(m);
      });
      vm.receive("slow");
    });

    expect((done.data as { ok: boolean }).ok).toBe(true);
    await vm.stop();
  });

  it("stop kills the subprocess; further receive calls return Err(ISOLATE_CLOSED)", async () => {
    const vm = createVm(async (self) => {
      self.send("pong");
    });

    let received = false;
    await new Promise<void>((resolve, reject) => {
      vm.subscribe(() => { received = true; resolve(); });
      vm.receive("ping");
      setTimeout(() => reject(new Error("pong did not arrive")), 5000);
    });
    expect(received).toBe(true);

    await vm.stop();
    const after = vm.receive("ping");
    expect(after.isErr).toBe(true);
    expect(after.category).toBe("ISOLATE_CLOSED");
  });

  it("rejects callbacks with dangerous patterns", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const vm = createVm(async (self) => {
      const evil = require("child_process");
      void evil;
      self.send("should-not-reach");
    });

    let received = false;
    vm.subscribe(() => { received = true; });
    vm.receive("go");
    await wait(300);

    expect(received).toBe(false);
    await vm.stop();
    errSpy.mockRestore();
  });

  it("multiple VMs are independent subprocesses", async () => {
    const vmA = createVm(async (self) => { self.send("result", { from: "A" }); });
    const vmB = createVm(async (self) => { self.send("result", { from: "B" }); });

    const results: string[] = [];
    const unsubA = vmA.subscribe((m) => {
      if (m.msg === "result") results.push((m.data as { from: string }).from);
    });
    const unsubB = vmB.subscribe((m) => {
      if (m.msg === "result") results.push((m.data as { from: string }).from);
    });

    vmA.receive("go");
    vmB.receive("go");
    await wait(200);
    unsubA();
    unsubB();

    expect(results).toContain("A");
    expect(results).toContain("B");

    await vmA.stop();
    await vmB.stop();
  });

  it("a hung vm subprocess cannot block the main process or other vms", async () => {
    const hung = createVm(async () => {
      while (true) { /* spin forever */ }
    });
    const healthy = createVm(async (self) => { self.send("alive"); });

    let mainTick = false;
    setTimeout(() => { mainTick = true; }, 50);

    const pong = new Promise<VmMessage>((resolve) => {
      healthy.subscribe((m) => {
        if (m.msg === "alive") resolve(m);
      });
      hung.receive("go");
      healthy.receive("ping");
    });

    const msg = await pong;
    await wait(150);

    expect(msg.msg).toBe("alive");
    expect(mainTick).toBe(true);

    await hung.stop();
    await healthy.stop();
  });

  it("an unexpected subprocess death (crash) is detected and marks the vm stopped", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const vm = createVm(async () => {
      void Promise.reject(new Error("crash"));
    });

    vm.receive("go");
    await wait(500);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining(`[vm ${vm.id}]`));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("unexpectedly"));

    const after = vm.receive("go");
    expect(after.isErr).toBe(true);
    expect(after.category).toBe("ISOLATE_CLOSED");
    await expect(vm.stop()).resolves.toBeUndefined();
    await wait(100);
    expect(errSpy).toHaveBeenCalledTimes(1);

    errSpy.mockRestore();
  });

  it("ctx.stop() stops the vm cleanly from inside", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      if (msg.msg === "first") {
        self.send("before-stop");
      } else {
        ctx.stop();
      }
    });

    const received: string[] = [];
    vm.subscribe((m) => received.push(m.msg));

    const gotFirst = new Promise<void>((resolve) => {
      vm.subscribe((m) => { if (m.msg === "before-stop") resolve(); });
    });
    vm.receive("first");
    await gotFirst;

    vm.receive("stop-now");
    await wait(300);
    vm.receive("first");
    await wait(200);

    expect(received).toEqual(["before-stop"]);
    await expect(vm.stop()).resolves.toBeUndefined();
  });

  it("a callback runtime error is surfaced and stops the vm", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const vm = createVm(async () => {
      throw new Error("boom in vm");
    });

    const received: string[] = [];
    vm.subscribe((m) => received.push(m.msg));

    vm.receive("go");
    await wait(400);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining(`[vm ${vm.id}]`));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("boom in vm"));

    expect(vm.receive("go").isErr).toBe(true);
    await wait(100);
    expect(received).toHaveLength(0);

    await expect(vm.stop()).resolves.toBeUndefined();
    errSpy.mockRestore();
  });
});

describe("resourceLimits", () => {
  it("accepts default resourceLimits config without breaking actors", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const actor = sup.spawn(async (self) => {
      self.send("ok", { data: "hello" });
    });

    const msg = await new Promise<VmMessage>((resolve) => {
      actor.subscribe((m) => {
        if (m.msg === "ok") resolve(m as unknown as VmMessage);
      });
      actor.receive("start");
    });

    expect((msg.data as { data: string }).data).toBe("hello");
    await sup.shutdown();
  });

  it("accepts custom resourceLimits", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      resourceLimits: { maxOldGenerationSizeMb: 256, maxYoungGenerationSizeMb: 16 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const actor = sup.spawn(async (self) => {
      self.send("ok", { data: "custom" });
    });

    const msg = await new Promise<VmMessage>((resolve) => {
      actor.subscribe((m) => {
        if (m.msg === "ok") resolve(m as unknown as VmMessage);
      });
      actor.receive("start");
    });

    expect((msg.data as { data: string }).data).toBe("custom");
    await sup.shutdown();
  });
});
