/**
 * Phase 6 — fan-out across actors with originator-side reduction.
 */

import { describe, expect, it } from "bun:test";
import { createServer } from "node:net";
import { createClusterGroup, createSupervisor, match } from "../../index";
import type {
  ActorAddress,
  ActorContext,
  ActorRef,
  ActorSelf,
  ClusterGroup,
  FanOutReport,
  Message,
  Supervisor,
} from "../../index";

const SECRET = "test-cluster-secret-value";
const CLUSTER = "compute";
const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

function createSup(node: string, cluster?: ClusterGroup): Supervisor {
  return createSupervisor({ node, cluster, maxActors: 32 });
}

async function stop(...parts: Array<Supervisor | ClusterGroup>): Promise<void> {
  for (const part of parts) if ("shutdown" in part) await part.shutdown();
  for (const part of parts) if ("close" in part && "config" in part) await part.close();
}

async function socketPair() {
  const b = createClusterGroup({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: 0 } },
    auth: { secret: SECRET },
  });
  const portB = (await b.ready()).port;
  const a = createClusterGroup({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: 0 }, peers: { b: `ws://127.0.0.1:${portB}` } },
    auth: { secret: SECRET },
  });
  await a.ready();
  return { a, b };
}

async function httpPair() {
  const [portA, portB] = [await freePort(), await freePort()];
  const b = createClusterGroup({
    name: CLUSTER,
    transport: { type: "http", listen: { port: portB }, peers: { a: `http://127.0.0.1:${portA}` } },
    auth: { secret: SECRET },
  });
  const a = createClusterGroup({
    name: CLUSTER,
    transport: { type: "http", listen: { port: portA }, peers: { b: `http://127.0.0.1:${portB}` } },
    auth: { secret: SECRET },
  });
  await a.ready();
  await b.ready();
  return { a, b };
}

const worker = () => (_self: ActorSelf, msg: unknown, ctx: ActorContext): void => {
  match(msg as Message, {
    work: (m) => ctx.reply(m, {
      index: (m.data as { shard?: number })?.shard,
      got: m.data,
    }),
    _: () => {},
  });
};

describe("local fan-out", () => {
  it("collects ordered per-target results", async () => {
    const sup = createSup("a");
    const targets = [0, 1, 2].map((i) => sup.spawn(worker(), { name: `w${i}` }));

    const report = await sup.fanOut(targets, "work", {
      dataFor: (_target, index) => ({ shard: index }),
      timeoutMs: 500,
    });

    expect(report.fulfilled).toBe(3);
    expect(report.failed).toBe(0);
    expect(report.results.map((r) => (r.reply!.data as { index: number }).index)).toEqual([0, 1, 2]);
    expect(report.results.map((r) => (r.reply!.data as { got: unknown }).got)).toEqual([
      { shard: 0 },
      { shard: 1 },
      { shard: 2 },
    ]);

    await stop(sup);
  });

  it("captures mixed failures without rejecting", async () => {
    const sup = createSup("a");
    const ok = sup.spawn(worker(), { name: "ok" });
    const silent = sup.spawn(() => {}, { name: "silent" });
    const missing: ActorAddress = { node: sup.node, actor: "missing" };

    const report = await sup.fanOut([ok, silent, missing], "work", { timeoutMs: 500 });

    expect(report.fulfilled).toBe(1);
    expect(report.failed).toBe(2);
    expect(report.results[0]!.ok).toBe(true);
    expect(report.results[1]!.error?.code).toBe("request_timeout");
    expect(report.results[2]!.error?.code).toBe("unknown_address");

    await stop(sup);
  });

  it("reduces successful replies in input order", async () => {
    const sup = createSup("a");
    const targets = [1, 2, 3].map((n) => sup.spawn((_self, msg, ctx) => {
      match(msg as Message, {
        work: (m) => ctx.reply(m, { n: (m.data as { n: number }).n }),
        _: () => {},
      });
    }, { name: `n${n}` }));

    const report = await sup.fanOut(targets, "work", {
      timeoutMs: 500,
      dataFor: (_target, index) => ({ n: index + 1 }),
      reduce: (replies) => replies.reduce((sum, r) => sum + (r.data as { n: number }).n, 0),
    });

    expect(report.reduced).toBe(6);

    const throwing = await sup.fanOut(targets, "work", {
      timeoutMs: 500,
      dataFor: (_target, index) => ({ n: index + 1 }),
      reduce: () => { throw new Error("reducer broke"); },
    });
    expect(throwing.reduced).toBeUndefined();
    expect(throwing.reduceError?.code).toBe("delivery_failed");
    expect(throwing.reduceError?.message).toContain("reducer broke");

    await stop(sup);
  });

  it("honors the concurrency limit", async () => {
    const sup = createSup("a");

    const targets = [0, 1, 2, 3].map((i) => sup.spawn(async (_self, msg, ctx) => {
      match(msg as Message, {
        work: async (m) => {
          await new Promise<void>((resolve) => setTimeout(resolve, 40));
          ctx.reply(m, { i: (m.data as { i: number }).i });
        },
        _: () => {},
      });
    }, { name: `w${i}` }));

    const started = Date.now();
    const report = await sup.fanOut(targets, "work", {
      concurrency: 2,
      timeoutMs: 1000,
      dataFor: (_target, index) => ({ i: index }),
    });
    const elapsed = Date.now() - started;

    expect(report.fulfilled).toBe(4);
    expect(elapsed).toBeGreaterThanOrEqual(70);

    await stop(sup);
  });

  it("handles empty and all-failed target lists", async () => {
    const sup = createSup("a");

    const empty = await sup.fanOut([], "work", { reduce: () => 1 });
    expect(empty.results).toEqual([]);
    expect(empty.fulfilled).toBe(0);
    expect(empty.reduced).toBeUndefined();

    const allFailed = await sup.fanOut(
      [{ node: sup.node, actor: "nope" }, { node: sup.node, actor: "nada" }],
      "work",
      { reduce: () => 1 },
    );
    expect(allFailed.failed).toBe(2);
    expect(allFailed.reduced).toBeUndefined();

    await stop(sup);
  });

  it("rejects invalid concurrency", async () => {
    const sup = createSup("a");
    const target = sup.spawn(worker(), { name: "w" });

    await expect(sup.fanOut([target], "work", { concurrency: 0 })).rejects.toThrow(/concurrency/);

    await stop(sup);
  });
});

describe("worker and remote fan-out", () => {
  it("worker caller fans out to local actors", async () => {
    const sup = createSup("a");
    const targets = [0, 1].map((i) => sup.spawn(worker(), { name: `w${i}` }));
    const caller = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { targets: ActorAddress[] } }, {
        go: async (m) => {
          const report = await ctx.fanOut(m.data.targets, "work", {
            dataFor: (_t, index) => ({ shard: index }),
            timeoutMs: 500,
          });
          self.emit("report", { fulfilled: report.fulfilled, failed: report.failed });
        },
        _: () => {},
      });
    }, { name: "caller" });

    const result = new Promise<{ fulfilled: number; failed: number }>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "report") resolve(m.data as { fulfilled: number; failed: number }); });
    });
    caller.receive({ msg: "go", data: { targets: targets.map((t) => t.address) } });

    expect(await result).toEqual({ fulfilled: 2, failed: 0 });

    await stop(sup);
  });

  it("socket.io fan-out across peer actors", async () => {
    const { a, b } = await socketPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const targets = [0, 1].map((i) => supB.spawn(worker(), { name: `remote-${i}` }));

    const report = await supA.fanOut(targets, "work", {
      dataFor: (_t, index) => ({ shard: index }),
      timeoutMs: 2000,
    });

    expect(report.fulfilled).toBe(2);
    expect(report.results.map((r) => (r.reply!.data as { index: number }).index)).toEqual([0, 1]);

    await stop(supA, supB, a, b);
  });

  it("http fan-out across peer actors", async () => {
    const { a, b } = await httpPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const targets = [0, 1].map((i) => supB.spawn(worker(), { name: `remote-${i}` }));

    const report = await supA.fanOut(targets, "work", {
      dataFor: (_t, index) => ({ shard: index }),
      timeoutMs: 2000,
    });

    expect(report.fulfilled).toBe(2);

    await stop(supA, supB, a, b);
  });

  it("cross-cluster entries are recorded per target", async () => {
    const one = createClusterGroup({
      name: "one",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    const two = createClusterGroup({
      name: "two",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    await one.ready();
    await two.ready();

    const sup = createSup("a", one);
    const target = sup.spawn(worker(), { name: "target", cluster: two });
    const caller = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { targets: ActorAddress[] } }, {
        go: async (m) => {
          const report = await ctx.fanOut(m.data.targets, "work", { timeoutMs: 200 });
          self.emit("report", { failed: report.failed, code: report.results[0]?.error?.code });
        },
        _: () => {},
      });
    }, { name: "caller" });

    const result = new Promise<{ failed: number; code?: string }>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "report") resolve(m.data as { failed: number; code?: string }); });
    });
    caller.receive({ msg: "go", data: { targets: [target.address] } });

    expect(await result).toEqual({ failed: 1, code: "cluster_mismatch" });

    await stop(sup, one, two);
  });
});

describe("fan-out report", () => {
  it("is a plain report, not a Result", async () => {
    const sup = createSup("a");
    const report: FanOutReport = await sup.fanOut([], "work");
    expect(Array.isArray(report.results)).toBe(true);
    expect(report.fulfilled).toBe(0);
    await stop(sup);
  });
});
