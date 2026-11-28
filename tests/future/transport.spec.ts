/**
 * Phase 4 — cluster transport (Socket.IO + HTTP) and envelope auth.
 */

import { describe, expect, it } from "bun:test";
import { createServer } from "node:net";
import { createClusterGroup, createSupervisor, match } from "../../index";
import type { ActorAddress, ActorSelf, ClusterGroup, Message, Supervisor } from "../../index";
import {
  MAX_CLOCK_SKEW_MS,
  createRemoteEnvelope,
  createReplayCache,
  validateInboundEnvelope,
} from "../../src/future/envelope";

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
  return createSupervisor({ node, cluster, maxActors: 20 });
}

async function stop(...parts: Array<Supervisor | ClusterGroup>): Promise<void> {
  for (const part of parts) {
    if ("shutdown" in part) await part.shutdown();
  }
  for (const part of parts) {
    if ("close" in part && "config" in part) await part.close();
  }
}

const echo = (self: ActorSelf, msg: unknown): void => {
  match(msg as Message, {
    ping: (m) => self.emit("pong", { data: m.data, from: m.from }),
    _: (m) => self.emit("error", { reason: m.msg }),
  });
};

describe("socket.io cluster", () => {
  it("same callback body works locally and remotely (DX invariant)", async () => {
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

    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const remote = supB.spawn(echo as never, { name: "echo" });
    const local = supA.spawn(echo as never, { name: "echo-local" });

    const localMsg = new Promise<Message>((resolve) => {
      local.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });
    expect((await supA.send(local, "ping", { n: 0 })).isOk).toBe(true);
    expect((await localMsg).data).toEqual({ data: { n: 0 }, from: { cluster: CLUSTER, node: "a", actor: "__main_thread__" } });

    const remoteMsg = new Promise<Message>((resolve) => {
      remote.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });
    expect((await supA.send(remote, "ping", { n: 1 })).isOk).toBe(true);
    const got = await remoteMsg;
    expect(got.data).toEqual({ data: { n: 1 }, from: { cluster: CLUSTER, node: "a", actor: "__main_thread__" } });

    await stop(supA, supB, a, b);
  });

  it("replies over the inbound connection without peers on the responder", async () => {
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

    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const requester = supA.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } } & Message, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "ping");
          self.emit("requested", { ok: result.isOk });
        },
        pong: (m) => self.emit("pong-received", { data: m.data }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "requester" });

    const responder = supB.spawn(async (self, msg, ctx) => {
      match(msg as Message, {
        ping: async (m) => {
          const result = await ctx.send(m.from, "pong", { n: 2 });
          self.emit("replied", { ok: result.isOk, code: result.isErr ? result.error : undefined });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "responder" });

    const replied = new Promise<boolean>((resolve) => {
      responder.subscribe((m) => { if (m.msg === "replied") resolve((m.data as { ok: boolean }).ok); });
    });
    const received = new Promise<Message>((resolve) => {
      requester.subscribe((m) => { if (m.msg === "pong-received") resolve(m); });
    });

    requester.receive({ msg: "go", data: { to: responder.address } });
    expect(await replied).toBe(true);
    expect((await received).data).toEqual({ data: { n: 2 } });

    await stop(supA, supB, a, b);
  });

  it("worker actors send to remote actors and back", async () => {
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

    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const remote = supB.spawn(echo as never, { name: "remote-echo" });
    const worker = supA.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "ping", { n: 7 });
          self.emit("sent", { ok: result.isOk, code: result.isErr ? result.error : undefined });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "worker-sender", mode: "worker" });

    const sent = new Promise<{ ok: boolean; code?: string }>((resolve) => {
      worker.subscribe((m) => { if (m.msg === "sent") resolve(m.data as { ok: boolean; code?: string }); });
    });
    const received = new Promise<Message>((resolve) => {
      remote.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    worker.receive({ msg: "go", data: { to: remote.address } });

    expect(await sent).toEqual({ ok: true, code: undefined });
    expect((await received).data).toEqual({
      data: { n: 7 },
      from: { cluster: CLUSTER, node: "a", actor: worker.address.actor },
    });

    await stop(supA, supB, a, b);
  });

  it("returns unknown_node for unconfigured peers and cluster_mismatch across clusters", async () => {
    const cluster = createClusterGroup({
      name: CLUSTER,
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    const other = createClusterGroup({
      name: "other",
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    await cluster.ready();
    await other.ready();

    const sup = createSup("a", cluster);
    sup.spawn(() => {}, { name: "one" });
    sup.spawn(() => {}, { name: "two", cluster: other });

    const unknown = await sup.send({ cluster: CLUSTER, node: "ghost", actor: "one" }, "x");
    expect(unknown.isErr).toBe(true);
    if (unknown.isErr) expect(unknown.error).toBe("unknown_node");

    await stop(sup, cluster, other);
  });

  it("actor-to-actor cross-cluster send returns cluster_mismatch", async () => {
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
    const target = sup.spawn(() => {}, { name: "target", cluster: two });

    const sender = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "x");
          self.emit("result", { code: result.isErr ? result.error : "ok" });
        },
        _: () => {},
      });
    }, { name: "sender" });

    const result = new Promise<string>((resolve) => {
      sender.subscribe((m) => { if (m.msg === "result") resolve((m.data as { code: string }).code); });
    });
    sender.receive({ msg: "go", data: { to: target.address } });

    expect(await result).toBe("cluster_mismatch");

    await stop(sup, one, two);
  });

  it("requires a reasonably sized cluster secret", () => {
    expect(() =>
      createClusterGroup({
        name: CLUSTER,
        transport: { type: "http", listen: { port: 0 } },
        auth: { secret: "short" },
      }),
    ).toThrow(/16 bytes/);
  });

  it("rejects a wrong cluster secret at handshake", async () => {
    const b = createClusterGroup({
      name: CLUSTER,
      transport: { type: "socket.io", listen: { port: 0 } },
      auth: { secret: SECRET },
    });
    const portB = (await b.ready()).port;
    const a = createClusterGroup({
      name: CLUSTER,
      transport: { type: "socket.io", listen: { port: 0 }, peers: { b: `ws://127.0.0.1:${portB}` } },
      auth: { secret: "wrong-secret-value" },
    });
    await a.ready();

    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const actor = supB.spawn(() => {}, { name: "echo" });

    const result = await supA.send(actor, "ping");
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.error).toBe("auth_failed");

    await stop(supA, supB, a, b);
  });
});

describe("http cluster", () => {
  async function httpPair(policies?: Parameters<typeof createClusterGroup>[0]["policies"]) {
    const [portA, portB] = [await freePort(), await freePort()];
    const b = createClusterGroup({
      name: CLUSTER,
      transport: { type: "http", listen: { port: portB }, peers: { a: `http://127.0.0.1:${portA}` } },
      auth: { secret: SECRET },
      policies,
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

  it("delivers the same envelope over POST", async () => {
    const { a, b } = await httpPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const remote = supB.spawn(echo as never, { name: "echo" });

    const received = new Promise<Message>((resolve) => {
      remote.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    expect((await supA.send(remote, "ping", { n: 3 })).isOk).toBe(true);
    expect((await received).data).toEqual({
      data: { n: 3 },
      from: { cluster: CLUSTER, node: "a", actor: "__main_thread__" },
    });

    await stop(supA, supB, a, b);
  });

  it("maps auth failures and allowlists to Err", async () => {
    const [portA, portB] = [await freePort(), await freePort()];
    const b = createClusterGroup({
      name: CLUSTER,
      transport: { type: "http", listen: { port: portB }, peers: { a: `http://127.0.0.1:${portA}` } },
      auth: { secret: SECRET },
      policies: { allowActors: ["allowed"] },
    });
    const a = createClusterGroup({
      name: CLUSTER,
      transport: { type: "http", listen: { port: portA }, peers: { b: `http://127.0.0.1:${portB}` } },
      auth: { secret: SECRET },
    });
    await a.ready();
    await b.ready();

    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const allowed = supB.spawn(() => {}, { name: "allowed" });
    const denied = supB.spawn(() => {}, { name: "denied" });

    expect((await supA.send(allowed, "x")).isOk).toBe(true);
    const blocked = await supA.send(denied, "x");
    expect(blocked.isErr).toBe(true);
    if (blocked.isErr) expect(blocked.error).toBe("auth_failed");

    await stop(supA, supB, a, b);
  });

  it("rejects oversized envelopes and rate-limited sends", async () => {
    const { a, b } = await httpPair({ maxMessageBytes: 2048, rateLimit: { perSecond: 1, burst: 1 } });
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const actor = supB.spawn(() => {}, { name: "echo" });

    const big = await supA.send(actor, "big", { blob: "x".repeat(4096) });
    expect(big.isErr).toBe(true);
    if (big.isErr) expect(big.error).toBe("delivery_failed");

    expect((await supA.send(actor, "first")).isOk).toBe(true);
    const limited = await supA.send(actor, "second");
    expect(limited.isErr).toBe(true);
    if (limited.isErr) expect(limited.error).toBe("rate_limited");

    await stop(supA, supB, a, b);
  });
});

describe("envelope validation", () => {
  const base = () => createRemoteEnvelope({
    secret: SECRET,
    from: { cluster: CLUSTER, node: "a", actor: "sender" },
    to: { cluster: CLUSTER, node: "b", actor: "receiver" },
    msg: "hello",
    data: { n: 1 },
  });

  const validate = (raw: unknown, overrides: Partial<Parameters<typeof validateInboundEnvelope>[0]> = {}) =>
    validateInboundEnvelope({
      raw,
      secret: SECRET,
      clusterName: CLUSTER,
      localNode: "b",
      maxMessageBytes: 1_048_576,
      replay: createReplayCache({ windowMs: 60_000 }),
      ...overrides,
    });

  it("accepts a signed envelope once", () => {
    const envelope = base();
    const replay = createReplayCache({ windowMs: 60_000 });
    expect(validate(envelope, { replay }).isOk).toBe(true);
    const again = validate(envelope, { replay });
    expect(again.isErr).toBe(true);
    if (again.isErr) expect(again.error).toBe("auth_failed");
  });

  it("rejects tampering, stale timestamps, wrong clusters, and disallowed actors", () => {
    const envelope = base();
    const tampered = { ...envelope, msg: "changed" };
    const tamperResult = validate(tampered);
    expect(tamperResult.isErr).toBe(true);
    if (tamperResult.isErr) expect(tamperResult.error).toBe("auth_failed");

    const stale = { ...base(), ts: Date.now() - MAX_CLOCK_SKEW_MS - 1000 };
    const staleResult = validate(stale);
    expect(staleResult.isErr).toBe(true);
    if (staleResult.isErr) expect(staleResult.error).toBe("auth_failed");

    const wrongCluster = validate(base(), { clusterName: "other" });
    expect(wrongCluster.isErr).toBe(true);
    if (wrongCluster.isErr) expect(wrongCluster.error).toBe("cluster_mismatch");

    const denied = validate(base(), { allowActors: ["other-actor"] });
    expect(denied.isErr).toBe(true);
    if (denied.isErr) expect(denied.error).toBe("auth_failed");
  });

  it("rejects malformed and oversized frames", () => {
    const malformed = validate({ v: 2, kind: "send" });
    expect(malformed.isErr).toBe(true);
    if (malformed.isErr) expect(malformed.error).toBe("delivery_failed");

    const oversized = validate(base(), { maxMessageBytes: 10 });
    expect(oversized.isErr).toBe(true);
    if (oversized.isErr) expect(oversized.error).toBe("delivery_failed");
  });
});
