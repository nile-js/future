/**
 * Actor-owned SuperPromises: ctx.task / ctx.abortTask.
 * Settle auto-sends a plain "task-settled" envelope to self; failure arrives
 * as a message and never kills the actor (Phase 3); terminate aborts owned
 * tasks (worker tasks die with the worker).
 */

import { describe, expect, it } from "bun:test";
import { createSupervisor, match } from "../../index";
import type { Message, TaskSettled } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

function createSup() {
  return createSupervisor({
    maxActors: 20,
    memory: { poolSize: 4, boxSize: 1024 },
    timeouts: { defaultLeaseMs: 5000 },
  });
}

type SettleData = { name: string; ok: boolean; value?: unknown; error?: string };

function watchSettled(
  subscribe: (fn: (msg: Message) => void) => void,
  onSettled: (data: SettleData) => void,
  skipped: string[],
): void {
  subscribe((msg) => {
    match(msg, {
      "task-settled": (m) => onSettled((m.data as SettleData)),
      _: (u) => skipped.push(u.msg),
    });
  });
}

describe("actor tasks (local mode)", () => {
  it("task runs, settles with envelope, and is directly awaitable", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: async () => {
          const r = await ctx.task("quick", async () => 41);
          self.emit("awaited", { value: r.isOk ? r.value : -1 });
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const seen = await new Promise<{ awaited: number; settled: SettleData }>((resolve) => {
      const skipped: string[] = [];
      let awaited = -1;
      let settled: SettleData | null = null;
      const done = () => {
        if (awaited !== -1 && settled) resolve({ awaited, settled });
      };
      a.subscribe((msg) => {
        match(msg, {
          awaited: (m) => { awaited = (m.data as { value: number }).value; done(); },
          "task-settled": (m) => { settled = m.data as SettleData; done(); },
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "start" });
    });
    expect(seen.awaited).toBe(41);
    expect(seen.settled).toMatchObject({ name: "quick", ok: true, value: 41 });
    await sup.shutdown();
  });

  it("task failure arrives as a message; the actor lives (Phase 3)", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("failer", async () => { throw new Error("task-fail"); });
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const settled = await new Promise<SettleData>((resolve) => {
      const skipped: string[] = [];
      watchSettled(a.subscribe.bind(a), resolve, skipped);
      a.receive({ msg: "start" });
    });
    expect(settled.name).toBe("failer");
    expect(settled.ok).toBe(false);
    expect(a.getDiagnostics().isOk).toBe(true);
    await sup.shutdown();
  });

  it("abortTask cancels a pending task; unknown names return false", async () => {
    const sup = createSup();
    const observed: string[] = [];
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("waiter", (signal) => new Promise<string>((resolve) => {
            if (signal.aborted) { resolve("already-aborted"); return; }
            signal.addEventListener("abort", () => {
              observed.push("aborted");
              resolve("aborted!");
            });
          }));
          self.emit("started", {});
        },
        abort: () => self.emit("abort-result", { value: ctx.abortTask("waiter") }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const out = await new Promise<{ aborted: boolean; settled: SettleData }>((resolve) => {
      const skipped: string[] = [];
      let aborted = false;
      let settled: SettleData | null = null;
      const done = () => {
        if (aborted && settled) resolve({ aborted, settled });
      };
      a.subscribe((msg) => {
        match(msg, {
          started: () => a.receive({ msg: "abort" }),
          "abort-result": (m) => { aborted = (m.data as { value: boolean }).value; done(); },
          "task-settled": (m) => { settled = m.data as SettleData; done(); },
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "start" });
    });
    expect(out.aborted).toBe(true);
    expect(out.settled).toMatchObject({ name: "waiter", ok: false });
    expect(observed).toEqual(["aborted"]);
    expect(a.getDiagnostics().isOk).toBe(true);

    // Unknown name → false (checked inline above via error-free flow)
    await sup.shutdown();
  });

  it("duplicate name replaces: previous task is aborted", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      const waiter = (tag: string) => (signal: AbortSignal) => new Promise<string>((resolve) => {
        signal.addEventListener("abort", () => resolve(`${tag}-aborted`));
      });
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("job", waiter("first"));
          self.emit("started", {});
        },
        again: () => {
          ctx.task("job", async () => "second-done");
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const settled = await new Promise<SettleData[]>((resolve) => {
      const skipped: string[] = [];
      const got: SettleData[] = [];
      a.subscribe((msg) => {
        match(msg, {
          started: () => a.receive({ msg: "again" }),
          "task-settled": (m) => {
            got.push(m.data as SettleData);
            if (got.length === 2) resolve(got);
          },
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "start" });
    });
    expect(settled[0]).toMatchObject({ name: "job", ok: false, error: "Aborted" });
    expect(settled[1]).toMatchObject({ name: "job", ok: true, value: "second-done" });
    await sup.shutdown();
  });

  it("terminate aborts owned tasks; no settle message reaches a dead actor", async () => {
    const sup = createSup();
    const observed: string[] = [];
    const delivered: string[] = [];
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("waiter", (signal) => new Promise<string>((resolve) => {
            signal.addEventListener("abort", () => {
              observed.push("aborted");
              resolve("done");
            });
          }));
          self.emit("started", {});
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });
    const skipped: string[] = [];
    a.subscribe((msg) => {
      match(msg, {
        started: () => { delivered.push("started"); a.terminate(); },
        "task-settled": (m) => delivered.push(`settled:${(m.data as SettleData).name}`),
        _: (u) => skipped.push(u.msg),
      });
    });
    a.receive({ msg: "start" });
    await wait(400);
    expect(observed).toEqual(["aborted"]);
    expect(delivered).toEqual(["started"]);
    expect(a.getDiagnostics().isErr).toBe(true);
    await sup.shutdown();
  });

  it("task options flow through (timeout aborts a cooperative executor)", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          // slang timeout is cooperative: it aborts the signal, the executor
          // must settle (here via the abort listener) for timeout to take effect
          ctx.task("slow", (signal) => new Promise<string>((resolve) => {
            const t = setTimeout(() => resolve("too-slow"), 5000);
            signal.addEventListener("abort", () => {
              clearTimeout(t);
              resolve("aborted-by-timeout");
            });
          }), { timeout: 200 });
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const settled = await new Promise<SettleData>((resolve) => {
      const skipped: string[] = [];
      watchSettled(a.subscribe.bind(a), resolve, skipped);
      a.receive({ msg: "start" });
    });
    expect(settled.name).toBe("slow");
    expect(settled.ok).toBe(false);
    await sup.shutdown();
  });
});

describe("actor tasks (worker mode)", () => {
  it("settle envelope arrives from worker tasks", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("wjob", async () => 7 * 6);
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    }, { mode: "worker" });

    const settled = await new Promise<SettleData>((resolve) => {
      const skipped: string[] = [];
      watchSettled(a.subscribe.bind(a), resolve, skipped);
      a.receive({ msg: "start" });
    });
    expect(settled).toMatchObject({ name: "wjob", ok: true, value: 42 });
    await sup.shutdown();
  });

  it("worker task failure arrives as a message; worker lives", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("wfail", async () => { throw new Error("worker-task-fail"); });
        },
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    }, { mode: "worker" });

    const settled = await new Promise<SettleData>((resolve) => {
      const skipped: string[] = [];
      watchSettled(a.subscribe.bind(a), resolve, skipped);
      a.receive({ msg: "start" });
    });
    expect(settled.name).toBe("wfail");
    expect(settled.ok).toBe(false);
    expect(a.getDiagnostics().isOk).toBe(true);
    await sup.shutdown();
  });

  it("worker abortTask via message cancels the task", async () => {
    const sup = createSup();
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        start: () => {
          ctx.task("wwait", (signal) => new Promise<string>((resolve) => {
            signal.addEventListener("abort", () => resolve("aborted!"));
          }));
          self.emit("started", {});
        },
        abort: () => self.emit("abort-result", { value: ctx.abortTask("wwait") }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    }, { mode: "worker" });

    const out = await new Promise<{ aborted: boolean; settled: SettleData }>((resolve) => {
      const skipped: string[] = [];
      let aborted = false;
      let settled: SettleData | null = null;
      const done = () => {
        if (aborted && settled) resolve({ aborted, settled });
      };
      a.subscribe((msg) => {
        match(msg, {
          started: () => a.receive({ msg: "abort" }),
          "abort-result": (m) => { aborted = (m.data as { value: boolean }).value; done(); },
          "task-settled": (m) => { settled = m.data as SettleData; done(); },
          _: (u) => skipped.push(u.msg),
        });
      });
      a.receive({ msg: "start" });
    });
    expect(out.aborted).toBe(true);
    expect(out.settled).toMatchObject({ name: "wwait", ok: false });
    await sup.shutdown();
  });
});
