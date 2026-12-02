/**
 * Cluster data refs (bounded JSON cache, fetched over the cluster).
 */

import { describe, expect, it } from "bun:test";
import { createServer } from "node:net";
import { createCluster, createSupervisor, match } from "../../index";
import type { Cluster, DataRef, Supervisor } from "../../index";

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

function createSup(node: string, cluster?: Cluster): Supervisor {
  return createSupervisor({ node, cluster, maxActors: 32 });
}

async function stop(...parts: Array<Supervisor | Cluster>): Promise<void> {
  for (const part of parts) if ("shutdown" in part) await part.shutdown();
  for (const part of parts) if ("close" in part && "config" in part) await part.close();
}

async function linkedPair(policies?: Parameters<typeof createCluster>[0]["policies"]) {
  const [portA, portB] = [await freePort(), await freePort()];
  const a = createCluster({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: portA }, peers: { b: `ws://127.0.0.1:${portB}` } },
    auth: { secret: SECRET },
    policies,
  });
  const b = createCluster({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: portB }, peers: { a: `ws://127.0.0.1:${portA}` } },
    auth: { secret: SECRET },
  });
  await a.ready();
  await b.ready();
  return { a, b };
}

async function soloCluster(policies?: Parameters<typeof createCluster>[0]["policies"]) {
  const cluster = createCluster({
    name: CLUSTER,
    transport: { type: "socket.io", listen: { port: 0 } },
    auth: { secret: SECRET },
    policies,
  });
  await cluster.ready();
  return cluster;
}

describe("local data refs", () => {
  it("puts, gets, and deletes a value", async () => {
    const cluster = await soloCluster();
    const sup = createSup("a", cluster);

    const put = await sup.data.put({ hello: "world" });
    expect(put.isOk).toBe(true);
    if (!put.isOk) return;

    const got = await sup.data.get(put.value);
    expect(got.isOk).toBe(true);
    if (got.isOk) expect(got.value).toEqual({ hello: "world" });

    const deleted = await sup.data.delete(put.value);
    expect(deleted.isOk).toBe(true);

    const missing = await sup.data.get(put.value);
    expect(missing.isErr).toBe(true);
    if (missing.isErr) expect(missing.category).toBe("DATA_NOT_FOUND");

    await stop(sup, cluster);
  });

  it("expires values by TTL and enforces maxBytes", async () => {
    const cluster = await soloCluster({ dataCache: { ttlMs: 40, maxBytes: 64 } });
    const sup = createSup("a", cluster);

    const put = await sup.data.put({ small: true });
    expect(put.isOk).toBe(true);
    if (put.isOk) {
      const big = await sup.data.put({ blob: "x".repeat(200) });
      expect(big.isErr).toBe(true);
      if (big.isErr) expect(big.category).toBe("DELIVERY_FAILED");

      await wait(60);
      const expired = await sup.data.get(put.value);
      expect(expired.isErr).toBe(true);
      if (expired.isErr) expect(expired.category).toBe("DATA_NOT_FOUND");
    }

    await stop(sup, cluster);
  });

  it("works from worker actors", async () => {
    const cluster = await soloCluster();
    const sup = createSup("a", cluster);

    const local = sup.spawn(async (self, _msg, ctx) => {
      const put = await ctx.data.put({ from: "local" });
      if (!put.isOk) { self.send("local", { ok: false }); return; }
      const got = await ctx.data.get(put.value);
      self.send("local", { ok: got.isOk, data: got.isOk ? got.value : undefined });
    }, { name: "local-data" });

    const localResult = new Promise<{ ok: boolean; data?: unknown }>((resolve) => {
      local.subscribe((m) => { if (m.msg === "local") resolve(m.data as { ok: boolean; data?: unknown }); });
    });
    local.receive("go");
    expect(await localResult).toEqual({ ok: true, data: { from: "local" } });

    const workerActor = sup.spawn(async (self, _msg, ctx) => {
      const put = await ctx.data.put({ from: "worker" });
      if (!put.isOk) { self.send("worker", { ok: false, category: put.category }); return; }
      const got = await ctx.data.get(put.value);
      self.send("worker", { ok: got.isOk, data: got.isOk ? got.value : undefined });
    }, { name: "worker-data" });

    const workerResult = new Promise<{ ok: boolean; data?: unknown; category?: string }>((resolve) => {
      workerActor.subscribe((m) => { if (m.msg === "worker") resolve(m.data as { ok: boolean; data?: unknown; category?: string }); });
    });
    workerActor.receive("go");
    expect(await workerResult).toEqual({ ok: true, data: { from: "worker" } });

    await stop(sup, cluster);
  });

  it("does not consume the user actor budget", async () => {
    const cluster = await soloCluster();
    const sup = createSupervisor({ node: "a", cluster, maxActors: 2 });

    expect((await sup.data.put({ ok: true })).isOk).toBe(true);
    const user = sup.spawn(() => {}, { name: "user" });
    const second = sup.spawn(() => {}, { name: "user-2" });
    expect(user.id).toBeDefined();
    expect(second.id).toBeDefined();
    expect(() => sup.spawn(() => {}, { name: "user-3" })).toThrow(/Max actors/);

    await stop(sup, cluster);
  });

  it("requires a cluster", async () => {
    const sup = createSup("a");
    const result = await sup.data.put({ n: 1 });
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.category).toBe("CLUSTER_MISMATCH");
    await sup.shutdown();
  });
});

describe("remote data refs", () => {
  it("fetches a ref from another node", async () => {
    const { a, b } = await linkedPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const put = await supA.data.put({ remote: true });
    expect(put.isOk).toBe(true);
    if (!put.isOk) return;

    const got = await supB.data.get(put.value);
    expect(got.isOk).toBe(true);
    if (got.isOk) expect(got.value).toEqual({ remote: true });

    await stop(supA, supB, a, b);
  });

  it("lets a remote actor resolve a ref passed in a message", async () => {
    const { a, b } = await linkedPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const put = await supA.data.put({ payload: 42 });
    expect(put.isOk).toBe(true);
    if (!put.isOk) return;

    const reader = supB.spawn((self, msg, ctx) => {
      match(msg, {
        read: async (m) => {
          const result = await ctx.data.get((m.data as { ref: DataRef }).ref);
          self.send("read", {
            ok: result.isOk,
            data: result.isOk ? result.value : undefined,
            category: result.isErr ? result.category : undefined,
          });
        },
        _: () => {},
      });
    }, { name: "reader" });

    const read = new Promise<{ ok: boolean; data?: unknown; category?: string }>((resolve) => {
      reader.subscribe((m) => { if (m.msg === "read") resolve(m.data as { ok: boolean; data?: unknown; category?: string }); });
    });
    reader.receive("read", { ref: put.value });

    expect(await read).toEqual({ ok: true, data: { payload: 42 }, category: undefined });

    await stop(supA, supB, a, b);
  });

  it("returns DATA_NOT_FOUND for unknown refs", async () => {
    const { a, b } = await linkedPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const put = await supA.data.put({ n: 1 });
    expect(put.isOk).toBe(true);
    if (!put.isOk) return;

    await supA.data.delete(put.value);
    const result = await supB.data.get(put.value);
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.category).toBe("DATA_NOT_FOUND");

    await stop(supA, supB, a, b);
  });
});
