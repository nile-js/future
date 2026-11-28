/**
 * Phase 5 — request/response over messaging (local, worker, remote).
 */

import { describe, expect, it } from "bun:test";
import { createServer } from "node:net";
import { createClusterGroup, createSupervisor, describeActorError, isRequestMessage, match } from "../../index";
import type { ActorAddress, ActorContext, ActorSelf, ClusterGroup, Message, Supervisor } from "../../index";
import {
  createRemoteEnvelope,
  createReplyEnvelope,
  validateReplyEnvelope,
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

const replier = (self: ActorSelf, msg: unknown, ctx: ActorContext): void => {
  match(msg as Message, {
    ping: (m) => ctx.reply(m, { pong: m.data }),
    _: (m) => self.emit("error", { reason: m.msg }),
  });
};

describe("local requests", () => {
  it("returns the reply message with the target's from", async () => {
    const sup = createSup("a");
    const target = sup.spawn(replier, { name: "target" });

    const result = await sup.request(target, "ping", { n: 1 });

    expect(result.isOk).toBe(true);
    if (result.isOk) {
      expect(result.value.msg).toBe("reply");
      expect(result.value.data).toEqual({ pong: { n: 1 } });
      expect(result.value.from).toEqual(target.address);
    }

    await stop(sup);
  });

  it("times out when the target never replies", async () => {
    const sup = createSup("a");
    const silent = sup.spawn(() => {}, { name: "silent" });

    const result = await sup.request(silent, "ping", undefined, { timeoutMs: 60 });

    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.error).toBe("request_timeout");

    await stop(sup);
  });

  it("reply on a non-request message is a no-op", async () => {
    const sup = createSup("a");
    const target = sup.spawn((self, msg, ctx) => {
      match(msg as Message, {
        normal: (m) => ctx.reply(m, { ignored: true }),
        ping: (m) => ctx.reply(m, { pong: m.data }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "target" });

    target.receive({ msg: "normal" });
    await wait(10);

    const result = await sup.request(target, "ping", { n: 2 });
    expect(result.isOk).toBe(true);
    if (result.isOk) expect(result.value.data).toEqual({ pong: { n: 2 } });

    await stop(sup);
  });

  it("unknown/terminated targets error without hanging", async () => {
    const sup = createSup("a");
    const actor = sup.spawn(() => {}, { name: "short" });

    const unknown = await sup.request({ node: sup.node, actor: "missing" }, "x");
    expect(unknown.isErr).toBe(true);
    if (unknown.isErr) {
      expect(unknown.error).toBe("unknown_address");
      const detail = describeActorError(unknown);
      expect(detail.code).toBe("unknown_address");
      expect(detail.message).toContain("Unknown actor address");
    }

    sup.terminateActor(actor.address);
    const terminated = await sup.request(actor, "x");
    expect(terminated.isErr).toBe(true);
    if (terminated.isErr) expect(terminated.error).toBe("unknown_address");

    await stop(sup);
  });

  it("only the request target can resolve the reply", async () => {
    const sup = createSup("a");
    const target = sup.spawn((self, msg) => {
      match(msg as Message, {
        ping: (m) => self.emit("seen", { id: m.id, isRequest: isRequestMessage(m) }),
        _: () => {},
      });
    }, { name: "target" });

    const intruder = sup.spawn((self, msg, ctx) => {
      match(msg as { msg: string; data: { id: string } }, {
        steal: (m) => {
          const accepted = ctx.reply(
            { msg: "reply", from: self.address, id: m.data.id },
            { stolen: true },
          );
          self.emit("stolen", { accepted });
        },
        _: () => {},
      });
    }, { name: "intruder" });

    const seen = new Promise<{ id: string; isRequest: boolean }>((resolve) => {
      target.subscribe((m) => { if (m.msg === "seen") resolve(m.data as { id: string; isRequest: boolean }); });
    });
    const stolen = new Promise<boolean>((resolve) => {
      intruder.subscribe((m) => { if (m.msg === "stolen") resolve((m.data as { accepted: boolean }).accepted); });
    });

    const request = sup.request(target, "ping", undefined, { timeoutMs: 100 });
    const details = await seen;
    expect(details.isRequest).toBe(true);

    intruder.receive({ msg: "steal", data: { id: details.id } });
    expect(await stolen).toBe(false);

    const result = await request;
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.error).toBe("request_timeout");

    await stop(sup);
  });

  it("correlates concurrent requests independently", async () => {
    const sup = createSup("a");
    const target = sup.spawn((self, msg, ctx) => {
      match(msg as Message, {
        ping: (m) => {
          const n = (m.data as { n: number }).n;
          setTimeout(() => ctx.reply(m, { n }), n % 3);
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "target" });

    const results = await Promise.all(
      [1, 2, 3, 4, 5].map((n) => sup.request(target, "ping", { n })),
    );

    expect(results.every((r) => r.isOk)).toBe(true);
    expect(results.map((r) => (r.isOk ? (r.value.data as { n: number }).n : -1))).toEqual([1, 2, 3, 4, 5]);

    await stop(sup);
  });
});

describe("worker requests", () => {
  it("worker caller requests a local actor", async () => {
    const sup = createSup("a");
    const target = sup.spawn(replier, { name: "target" });
    const caller = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.request(m.data.to, "ping", { n: 3 }, { timeoutMs: 500 });
          self.emit("result", {
            code: result.isOk ? "ok" : result.error,
            data: result.isOk ? result.value.data : undefined,
          });
        },
        _: () => {},
      });
    }, { name: "caller", mode: "worker" });

    const result = new Promise<{ code: string; data?: unknown }>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "result") resolve(m.data as { code: string; data?: unknown }); });
    });
    caller.receive({ msg: "go", data: { to: target.address } });

    expect(await result).toEqual({ code: "ok", data: { pong: { n: 3 } } });

    await stop(sup);
  });

  it("worker target replies to a local caller", async () => {
    const sup = createSup("a");
    const target = sup.spawn((_self, msg, ctx) => {
      match(msg as Message, {
        ping: (m) => ctx.reply(m, { pong: m.data }),
        _: () => {},
      });
    }, { name: "worker-target", mode: "worker" });

    const result = await sup.request(target, "ping", { n: 4 }, { timeoutMs: 500 });
    expect(result.isOk).toBe(true);
    if (result.isOk) expect(result.value.data).toEqual({ pong: { n: 4 } });

    await stop(sup);
  });
});

describe("remote requests", () => {
  it("socket.io request/reply with the same callback as local", async () => {
    const { a, b } = await socketPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const remote = supB.spawn(replier, { name: "remote" });

    const result = await supA.request(remote, "ping", { n: 5 }, { timeoutMs: 2000 });
    expect(result.isOk).toBe(true);
    if (result.isOk) {
      expect(result.value.msg).toBe("reply");
      expect(result.value.data).toEqual({ pong: { n: 5 } });
      expect(result.value.from).toEqual(remote.address);
    }

    await stop(supA, supB, a, b);
  });

  it("remote timeout returns request_timeout", async () => {
    const { a, b } = await socketPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const silent = supB.spawn(() => {}, { name: "silent" });

    const result = await supA.request(silent, "ping", undefined, { timeoutMs: 80 });
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.error).toBe("request_timeout");

    await stop(supA, supB, a, b);
  });

  it("http request/reply uses the POST response", async () => {
    const { a, b } = await httpPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const remote = supB.spawn(replier, { name: "remote" });

    const result = await supA.request(remote, "ping", { n: 6 }, { timeoutMs: 2000 });
    expect(result.isOk).toBe(true);
    if (result.isOk) expect(result.value.data).toEqual({ pong: { n: 6 } });

    await stop(supA, supB, a, b);
  });

  it("http timeout maps 504 to request_timeout", async () => {
    const { a, b } = await httpPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);
    const silent = supB.spawn(() => {}, { name: "silent" });

    const result = await supA.request(silent, "ping", undefined, { timeoutMs: 80 });
    expect(result.isErr).toBe(true);
    if (result.isErr) expect(result.error).toBe("request_timeout");

    await stop(supA, supB, a, b);
  });

  it("actor-to-actor remote request with a worker target", async () => {
    const { a, b } = await socketPair();
    const supA = createSup("a", a);
    const supB = createSup("b", b);

    const remoteWorker = supB.spawn((_self, msg, ctx) => {
      match(msg as Message, {
        ping: (m) => ctx.reply(m, { pong: m.data }),
        _: () => {},
      });
    }, { name: "remote-worker", mode: "worker" });

    const caller = supA.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.request(m.data.to, "ping", { n: 7 }, { timeoutMs: 2000 });
          self.emit("result", { code: result.isOk ? "ok" : result.error });
        },
        _: () => {},
      });
    }, { name: "caller" });

    const result = new Promise<string>((resolve) => {
      caller.subscribe((m) => { if (m.msg === "result") resolve((m.data as { code: string }).code); });
    });
    caller.receive({ msg: "go", data: { to: remoteWorker.address } });

    expect(await result).toBe("ok");

    await stop(supA, supB, a, b);
  });

  it("cross-cluster requests return cluster_mismatch", async () => {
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
          const result = await ctx.request(m.data.to, "x", undefined, { timeoutMs: 100 });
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
});

describe("reply envelope validation", () => {
  const build = () => {
    const request = createRemoteEnvelope({
      secret: SECRET,
      from: { cluster: CLUSTER, node: "a", actor: "caller" },
      to: { cluster: CLUSTER, node: "b", actor: "target" },
      msg: "ping",
      data: { n: 1 },
      kind: "request",
      timeoutMs: 1000,
    });
    const reply = createReplyEnvelope({
      secret: SECRET,
      request,
      from: { cluster: CLUSTER, node: "b", actor: "target" },
      data: { pong: { n: 1 } },
    });
    return { request, reply };
  };

  const validate = (request: ReturnType<typeof build>["request"], raw: unknown) =>
    validateReplyEnvelope({
      raw,
      secret: SECRET,
      clusterName: CLUSTER,
      localNode: "a",
      request,
      maxMessageBytes: 1_048_576,
    });

  it("accepts a matching signed reply", () => {
    const { request, reply } = build();
    expect(validate(request, reply).isOk).toBe(true);
  });

  it("rejects tampered, wrong-id, and foreign replies", () => {
    const { request, reply } = build();

    const tampered = validate(request, { ...reply, data: { pong: { n: 999 } } });
    expect(tampered.isErr).toBe(true);
    if (tampered.isErr) expect(tampered.error).toBe("auth_failed");

    const wrongId = validate(request, { ...reply, id: "other" });
    expect(wrongId.isErr).toBe(true);
    if (wrongId.isErr) expect(wrongId.error).toBe("auth_failed");

    const foreign = validate(request, {
      ...reply,
      from: { cluster: CLUSTER, node: "c", actor: "target" },
    });
    expect(foreign.isErr).toBe(true);
    if (foreign.isErr) expect(foreign.error).toBe("auth_failed");
  });
});
