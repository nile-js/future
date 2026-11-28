import { describe, expect, it, vi } from "bun:test";
import { createVm } from "../../src/future/vm";
import { createSupervisor } from "../../src/future/supervisor";
import type { VmMessage } from "../../src/future/types";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

// ============================================================================
// createVm — isolated subprocess for untrusted code
// ============================================================================

describe("createVm", () => {
  it("runs the callback in a subprocess and delivers messages both ways", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      const input = msg as { input: string };
      self.emit("echo", { text: input.input });
    });

    const received = await new Promise<VmMessage>((resolve) => {
      vm.receive((m) => {
        if (m.msg === "echo") resolve(m);
      });
      vm.send({ input: "hello vm" });
    });

    expect(received.msg).toBe("echo");
    expect((received.data as { text: string }).text).toBe("hello vm");
    expect(received.from).toBe(vm.id);

    await vm.close();
  });

  it("supports pattern matching inside the callback (runtime ergonomics)", async () => {
    const vm = createVm(async (self, msg) => {
      const m = msg as { msg: string; data?: { value: number } };
      if (m.msg === "double") {
        self.emit("result", { value: m.data!.value * 2 });
      } else {
        self.emit("unknown", { received: m.msg });
      }
    });

    const results: string[] = [];
    const unsub = vm.receive((m) => {
      results.push(`${m.msg}:${JSON.stringify(m.data)}`);
    });

    vm.send({ msg: "double", data: { value: 21 } });
    vm.send({ msg: "whatever" });
    await wait(200);
    unsub();

    expect(results).toContain('result:{"value":42}');
    expect(results).toContain('unknown:{"received":"whatever"}');

    await vm.close();
  });

  it("vm.send delivers to the callback; async callbacks are awaited", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      const m = msg as { msg: string };
      if (m.msg === "slow") {
        await new Promise((r) => setTimeout(r, 50));
        self.emit("slow-done", { ok: true });
      }
    });

    const done = await new Promise<VmMessage>((resolve) => {
      vm.receive((m) => {
        if (m.msg === "slow-done") resolve(m);
      });
      vm.send({ msg: "slow" });
    });

    expect((done.data as { ok: boolean }).ok).toBe(true);
    await vm.close();
  });

  it("close kills the subprocess; further sends are no-ops", async () => {
    const vm = createVm(async (self, msg) => {
      self.emit("pong");
    });

    let received = false;
    await new Promise<void>((resolve, reject) => {
      vm.receive(() => { received = true; resolve(); });
      vm.send({ ping: true });
      setTimeout(() => reject(new Error("pong did not arrive")), 5000);
    });
    expect(received).toBe(true);

    await vm.close();
    vm.send({ ping: true }); // no-op after close
    await wait(100);
    expect(received).toBe(true); // nothing new arrived
  });

  it("rejects callbacks with dangerous patterns", async () => {
    const vm = createVm(async (self, msg) => {
      const evil = require("child_process");
      self.emit("should-not-reach");
    });

    // The subprocess rejects the callback at INIT and exits with an error
    // message on stderr — the VM simply never becomes responsive.
    let received = false;
    vm.receive(() => { received = true; });
    vm.send({ go: true });
    await wait(300);

    expect(received).toBe(false);
    await vm.close();
  });

  it("multiple VMs are independent subprocesses", async () => {
    const vmA = createVm(async (self, msg) => {
      self.emit("result", { from: "A" });
    });
    const vmB = createVm(async (self, msg) => {
      self.emit("result", { from: "B" });
    });

    const results: string[] = [];
    const unsubA = vmA.receive((m) => {
      if (m.msg === "result") results.push((m.data as { from: string }).from);
    });
    const unsubB = vmB.receive((m) => {
      if (m.msg === "result") results.push((m.data as { from: string }).from);
    });

    vmA.send({ go: true });
    vmB.send({ go: true });
    await wait(200);
    unsubA();
    unsubB();

    expect(results).toContain("A");
    expect(results).toContain("B");

    await vmA.close();
    await vmB.close();
  });

  it("a hung vm subprocess cannot block the main process or other vms", async () => {
    const hung = createVm(async (self, msg) => {
      while (true) { /* spin forever — subprocess never yields */ }
    });
    const healthy = createVm(async (self, msg) => {
      self.emit("alive");
    });

    let mainTick = false;
    setTimeout(() => { mainTick = true; }, 50);

    const pong = new Promise<VmMessage>((resolve) => {
      healthy.receive((m) => {
        if (m.msg === "alive") resolve(m);
      });
      hung.send({ go: true }); // hangs the vm subprocess
      healthy.send({ ping: true });
    });

    const msg = await pong;
    await wait(150); // give the main-loop timer room to fire

    expect(msg.msg).toBe("alive");
    expect(mainTick).toBe(true);

    await hung.close();
    await healthy.close();
  });

  it("an unexpected subprocess death (crash) is detected and marks the vm closed", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const vm = createVm(async (self, msg) => {
      void Promise.reject(new Error("crash"));
    });

    vm.send({ go: true });
    await wait(500);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining(`[vm ${vm.id}]`));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("unexpectedly"));

    expect(() => vm.send({ go: true })).not.toThrow();
    await expect(vm.close()).resolves.toBeUndefined();
    await wait(100);
    expect(errSpy).toHaveBeenCalledTimes(1);

    errSpy.mockRestore();
  });

  it("ctx.terminate() closes the vm cleanly from inside", async () => {
    const vm = createVm(async (self, msg, ctx) => {
      const m = msg as { cmd: string };
      if (m.cmd === "first") {
        self.emit("before-terminate");
      } else {
        ctx.terminate();
      }
    });

    const received: string[] = [];
    vm.receive((m) => received.push(m.msg as string));

    const gotFirst = new Promise<void>((resolve) => {
      vm.receive((m) => {
        if (m.msg === "before-terminate") resolve();
      });
    });
    vm.send({ cmd: "first" });
    await gotFirst;

    vm.send({ cmd: "terminate" });
    await wait(300);
    vm.send({ cmd: "first" });
    await wait(200);

    expect(received).toEqual(["before-terminate"]);
    await expect(vm.close()).resolves.toBeUndefined();
  });

  it("a callback runtime error is surfaced and closes the vm", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    const vm = createVm(async (self, msg) => {
      throw new Error("boom in vm");
    });

    const received: string[] = [];
    vm.receive((m) => received.push(m.msg as string));

    vm.send({ go: true });
    await wait(400);

    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining(`[vm ${vm.id}]`));
    expect(errSpy).toHaveBeenCalledWith(expect.stringContaining("boom in vm"));

    vm.send({ go: true });
    await wait(100);
    expect(received).toHaveLength(0);

    await expect(vm.close()).resolves.toBeUndefined();
    errSpy.mockRestore();
  });
});

// ============================================================================
// resourceLimits — per-worker heap caps
// ============================================================================

describe("resourceLimits", () => {
  it("accepts default resourceLimits config without breaking actors", async () => {
    const sup = createSupervisor({
      maxActors: 5,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const actor = sup.spawn(async (self) => {
      self.emit("ok", { data: "hello" });
    }, { mode: "worker" });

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
      maxActors: 5,
      memory: { poolSize: 2, boxSize: 1024 },
      resourceLimits: { maxOldGenerationSizeMb: 256, maxYoungGenerationSizeMb: 16 },
      timeouts: { defaultLeaseMs: 2000 },
    });

    const actor = sup.spawn(async (self) => {
      self.emit("ok", { data: "custom" });
    }, { mode: "worker" });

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
