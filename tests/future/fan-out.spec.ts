/**
 * Reactive fan-out — bounded-concurrency dispatch with per-target delivery outcomes.
 */

import { describe, expect, it } from "bun:test";
import { createServer } from "node:net";
import { createCluster, createSupervisor, match } from "../../index";
import type { ActorAddress, ActorContext, ActorSelf, Cluster, FanOutReport, Message, Supervisor } from "../../index";

const SECRET = "test-cluster-secret-value";
const CLUSTER = "compute";

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const address = server.address();
  const port = typeof address === "object" && address ? address.port : 0;
  await new Promise<void>((resolve) => server.close(() => resolve()));
  return port;
}

function createSup(node: string, cluster?: Cluster): Supervisor {
  return createSupervisor({ node, cluster, maxActors: 32 });
}

async function stopAll(...parts: Array<Supervisor | Cluster>): Promise<void> {
  for (const part of parts) if ("shutdown" in part) await part.shutdown();
  for (const part of parts) if ("close" in part && "config" in part) await part.close();
}

async function socketPair() {
  const b = createCluster({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: 0 } },
    auth: { secret: SECRET },
  });
  const portB = (await b.ready()).port;
  const a = createCluster({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: 0 }, peers: { b: `ws://127.0.0.1:${portB}` } },
    auth: { secret: SECRET },
  });
  await a.ready();
  return { a, b };
}

async function httpPair() {
  const [portA, portB] = [await freePort(), await freePort()];
  const b = createCluster({
    name: CLUSTER,
    transport: { type: "http", listen: { port: portB }, peers: { a: `http://127.0.0.1:${portA}` } },
    auth: { secret: SECRET },
  });
  const a = createCluster({
    name: CLUSTER,
    transport: { type: "http", listen: { port: portA }, peers: { b: `http://127.0.0.1:${portB}` } },
    auth: { secret: SECRET },
  });
  await a.ready();
  await b.ready();
  return { a, b };
}

const worker = () => (self: ActorSelf, msg: Message, _ctx: ActorContext): void => {
  match(msg, {
    work: (m) => self.send("done", { shard: (m.data as { shard?: number })?.shard, got: m.data }),
    _: () => {},
  });
};

describe("local fan-out", () => {
  it("dispatches ordered per-target payloads and delivers to every actor", async () => {
    const sup = createSup("a");
    const targets = [0, 1, 2].map((i) => sup.spawn(worker(), { name: `w${i}` }));

    const seen: number[] = [];
    const allDone = new Promise<void>((resolve) => {
      for (const t of targets) {
        t.subscribe((m) => {
          if (m.msg === "done") {
            seen.push((m.data as { shard: number }).shard);
            if (seen.length === 3) resolve();
          }
        });
      }
    });

    const report = await sup.fanOut("work", undefined, {
      to: targets,
      dataFor: (_target, index) => ({ shard: index }),
    });

    expect(report.fulfilled).toBe(3);
    expect(report.failed).toBe(0);
    expect(report.results.map((r) => r.index)).toEqual([0, 1, 2]);
    await allDone;
    expect(seen.sort()).toEqual([0, 1, 2]);

    await stopAll(sup);
  });

  it("captures mixed delivery failures without rejecting", async () => {
    const sup = createSup("a");
    const ok = sup.spawn(worker(), { name: "ok" });
    const missing: ActorAddress = { node: sup.node, actor: "missing" };

    const report = await sup.fanOut("work", { x: 1 }, { to: [ok, missing] });

    expect(report.fulfilled).toBe(1);
    expect(report.failed).toBe(1);
    expect(report.results[0]!.ok).toBe(true);
    expect(report.results[1]!.ok).toBe(false);
    expect(report.results[1]!.error?.category).toBe("UNKNOWN_ADDRESS");

    await stopAll(sup);
  });

  it("handles empty and all-failed target lists", async () => {
    const sup = createSup("a");

    const empty = await sup.fanOut("work", {}, { to: [] });
    expect(empty.results).toEqual([]);
    expect(empty.fulfilled).toBe(0);
    expect(empty.failed).toBe(0);

    const allFailed = await sup.fanOut("work", {}, {
      to: [{ node: sup.node, actor: "nope" }, { node: sup.node, actor: "nada" }],
    });
    expect(allFailed.failed).toBe(2);
    expect(allFailed.fulfilled).toBe(0);

    await stopAll(sup);
  });

  it("rejects invalid concurrency", async () => {
    const sup = createSup("a");
    const target = sup.spawn(worker(), { name: "w" });

    await expect(sup.fanOut("work", {}, { to: [target], concurrency: 0 })).rejects.toThrow(/concurrency/);

    await stopAll(sup);
  });
});

describe("worker and remote fan-out", () => {
  it("worker caller fans out to local actors", async () => {
    const sup = createSup("a");
    const targets = [0, 1].map((i) => sup.spawn(worker(), { name: `w${i}` }));
    const caller = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        go: async (m) => {
          const report = await ctx.fanOut("work", undefined, {
            to: (m.data as { targets: ActorAddress[] }).targets,
            dataFor: (_t, index) => ({ shard: index }),
          });
          self.send("report", { fulfilled: report.fulfilled, failed: report.failed });
        },
        _: () => {},
      });
    }, { name: "caller" });

    const result = new Promise<{ fulfilled: number; failed: number }>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "report") resolve(m.data as { fulfilled: number; failed: number }); });
    });
    caller.receive("go", { targets: targets.map((t) => t.address) });

    expect(await result).toEqual({ fulfilled: 2, failed: 0 });

    await stopAll(sup);
  });

  it("socket.io fan-out across peer actors", async () => {
    const { a, b } = await socketPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const targets = [0, 1].map((i) => supB.spawn(worker(), { name: `remote-${i}` }));

    const report = await supA.fanOut("work", undefined, {
      to: targets,
      dataFor: (_t, index) => ({ shard: index }),
    });

    expect(report.fulfilled).toBe(2);
    expect(report.failed).toBe(0);

    await stopAll(supA, supB, a, b);
  });

  it("http fan-out across peer actors", async () => {
    const { a, b } = await httpPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const targets = [0, 1].map((i) => supB.spawn(worker(), { name: `remote-${i}` }));

    const report = await supA.fanOut("work", undefined, {
      to: targets,
      dataFor: (_t, index) => ({ shard: index }),
    });

    expect(report.fulfilled).toBe(2);

    await stopAll(supA, supB, a, b);
  });

  it("cross-cluster entries are recorded per target", async () => {
    const one = createCluster({
      name: "one",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    const two = createCluster({
      name: "two",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    await one.ready();
    await two.ready();

    const sup = createSup("a", one);
    const target = sup.spawn(worker(), { name: "target", cluster: two });
    const caller = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        go: async (m) => {
          const report = await ctx.fanOut("work", {}, { to: (m.data as { targets: ActorAddress[] }).targets });
          self.send("report", { failed: report.failed, category: report.results[0]?.error?.category });
        },
        _: () => {},
      });
    }, { name: "caller" });

    const result = new Promise<{ failed: number; category?: string }>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "report") resolve(m.data as { failed: number; category?: string }); });
    });
    caller.receive("go", { targets: [target.address] });

    expect(await result).toEqual({ failed: 1, category: "CLUSTER_MISMATCH" });

    await stopAll(sup, one, two);
  });
});

describe("fan-out report", () => {
  it("is a plain report, not a Result", async () => {
    const sup = createSup("a");
    const report: FanOutReport = await sup.fanOut("work", undefined, { to: [] });
    expect(Array.isArray(report.results)).toBe(true);
    expect(report.fulfilled).toBe(0);
    await stopAll(sup);
  });
});
