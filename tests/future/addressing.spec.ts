/**
 * Phase 3 — actor addressing.
 * Addresses are serializable identity; directed sends route through the same
 * delivery paths as Tier 1/Tier 2 messages and carry an address `from`.
 */

import { describe, expect, it } from "bun:test";
import { createSupervisor, match } from "../../index";
import type { ActorAddress, Message } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

function createSup(node?: string) {
  return createSupervisor({
    maxActors: 32,
    memory: { poolSize: 4, boxSize: 1024 },
    timeouts: { defaultLeaseMs: 5000 },
    ...(node === undefined ? {} : { node }),
  });
}

const MAIN_THREAD_ADDRESS = (node: string): ActorAddress => ({ node, actor: "__main_thread__" });

describe("actor addresses", () => {
  it("named actor gets a stable address on the supervisor node", async () => {
    const sup = createSup("node-a");
    const actor = sup.spawn(() => {}, { name: "greeter" });

    expect(sup.node).toBe("node-a");
    expect(actor.address).toEqual({ node: "node-a", actor: "greeter" });

    await sup.shutdown();
  });

  it("defaults to a generated node and the instance id for unnamed actors", async () => {
    const supA = createSup();
    const supB = createSup();
    const actor = supA.spawn(() => {});

    expect(actor.address.node).toBe(supA.node);
    expect(actor.address.actor).toBe(actor.id);
    expect(supA.node).not.toBe(supB.node);

    await supA.shutdown();
    await supB.shutdown();
  });

  it("rejects duplicate actor names", async () => {
    const sup = createSup();
    sup.spawn(() => {}, { name: "unique" });

    expect(() => sup.spawn(() => {}, { name: "unique" })).toThrow(/already in use/);

    await sup.shutdown();
  });

  it("works with zero config", async () => {
    const sup = createSupervisor();
    const actor = sup.spawn(() => {});

    expect(actor.address.node).toBe(sup.node);

    await sup.shutdown();
  });

  it("link/monitor/stop accept addresses", async () => {
    const sup = createSup();
    const a = sup.spawn(() => {}, { name: "a" });
    const b = sup.spawn(() => {}, { name: "b" });

    a.link(b.address);
    a.stop();
    await wait(20);

    expect(b.getDiagnostics().isOk).toBe(false);

    await sup.shutdown();
  });

  it("self.address matches the ref address", async () => {
    const sup = createSup();
    const actor = sup.spawn((self) => { self.send("addr", { address: self.address }); }, { name: "selfish" });

    const got = await new Promise<Message>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "addr") resolve(m); });
      actor.receive("go");
    });

    expect((got.data as { address: ActorAddress }).address).toEqual(actor.address);

    await sup.shutdown();
  });
});

describe("directed sends", () => {
  it("local actor sends to another local actor with an address from", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg, {
        ping: (m) => self.send("received", { data: m.data, from: m.from }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "receiver" });

    const sender = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        go: async (m) => {
          const { to } = m.data as { to: ActorAddress };
          const result = await ctx.send("ping", { n: 1 }, { to });
          self.send("sent", { ok: result.isOk });
        },
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "sender" });

    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "received") resolve(m); });
    });

    sender.receive("go", { to: receiver.address });
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };

    expect(payload.data).toEqual({ n: 1 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("supervisor.send delivers from the main-thread address", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg, {
        hello: (m) => self.send("got", { from: m.from, data: m.data }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "inbox" });

    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "got") resolve(m); });
    });

    const sent = await sup.send("hello", { x: 1 }, { to: receiver.address });
    expect(sent.isOk).toBe(true);

    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ x: 1 });
    expect(payload.from).toEqual(MAIN_THREAD_ADDRESS(sup.node));

    await sup.shutdown();
  });

  it("actor sends to another worker actor", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg, {
        ping: (m) => self.send("pong", { from: m.from, data: m.data }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "worker-receiver" });

    const sender = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        go: async (m) => {
          const { to } = m.data as { to: ActorAddress };
          const result = await ctx.send("ping", { n: 2 }, { to });
          self.send("sent", { ok: result.isOk });
        },
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "local-sender" });

    const sent = new Promise<boolean>((resolve) => {
      sender.subscribe((m) => { if (m.msg === "sent") resolve((m.data as { ok: boolean }).ok); });
    });
    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    sender.receive("go", { to: receiver.address });

    expect(await sent).toBe(true);
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ n: 2 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("worker actor sends to another actor and reports category on failure", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg, {
        ping: (m) => self.send("pong", { from: m.from, data: m.data }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "local-receiver" });

    const sender = sup.spawn((self, msg, ctx) => {
      match(msg, {
        go: async (m) => {
          const { to } = m.data as { to: ActorAddress };
          const result = await ctx.send("ping", { n: 3 }, { to });
          self.send("sent", { ok: result.isOk, category: result.isErr ? result.category : undefined });
        },
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "worker-sender" });

    const sent = new Promise<{ ok: boolean; category?: string }>((resolve) => {
      sender.subscribe((m) => {
        if (m.msg === "sent") resolve(m.data as { ok: boolean; category?: string });
      });
    });
    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    sender.receive("go", { to: receiver.address });

    const result = await sent;
    expect(result).toEqual({ ok: true, category: undefined });
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ n: 3 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("returns Err for unknown and stopped addresses", async () => {
    const sup = createSup();
    const actor = sup.spawn(() => {}, { name: "short-lived" });

    const unknown = await sup.send("x", undefined, { to: { node: sup.node, actor: "nope" } });
    expect(unknown.isErr).toBe(true);
    if (unknown.isErr) expect(unknown.category).toBe("UNKNOWN_ADDRESS");

    sup.stop(actor.address);
    const stopped = await sup.send("x", undefined, { to: actor.address });
    expect(stopped.isErr).toBe(true);
    if (stopped.isErr) expect(stopped.category).toBe("UNKNOWN_ADDRESS");

    await sup.shutdown();
  });

  it("unclustered actors are local-only", async () => {
    const sup = createSup("node-a");
    const actor = sup.spawn(() => {}, { name: "local-only" });

    const result = await sup.send("x", undefined, { to: { node: "node-b", actor: actor.address.actor } });
    expect(result.isErr).toBe(true);
    if (result.isErr) {
      expect(result.category).toBe("CLUSTER_MISMATCH");
      expect(result.error).toContain("local-only");
    }

    await sup.shutdown();
  });
});

describe("address lifecycle", () => {
  it("named address survives a supervised restart", async () => {
    const sup = createSup();
    const group = sup.createGroup({
      strategy: "one-for-one",
      retry: { max: 5, backoff: "fixed", delayMs: 1 },
    });

    const actor = group.spawn((self, msg) => {
      match(msg, {
        boom: () => { throw new Error("boom"); },
        who: () => self.send("alive", { id: self.id }),
        _: () => {},
      });
    }, { name: "restartable" });

    const address = actor.address;
    const oldId = actor.id;

    const alive: Array<{ id: string; from: ActorAddress }> = [];
    sup.subscribe((m) => {
      if (m.msg === "alive") {
        alive.push({ id: (m.data as { id: string }).id, from: m.from });
      }
    });

    actor.receive("boom");

    const deadline = Date.now() + 3000;
    while (Date.now() < deadline && !alive.some((a) => a.id !== oldId)) {
      await sup.send("who", undefined, { to: address });
      await wait(20);
    }

    const restarted = alive.find((a) => a.id !== oldId);
    expect(restarted).toBeDefined();
    expect(restarted!.from).toEqual(address);

    await sup.shutdown();
  });

  it("Tier 2 inbox messages carry an address from", async () => {
    const sup = createSup();
    const reader = sup.spawn((self, msg) => {
      match(msg, {
        payload: (m) => self.send("read", { from: m.from, hasHandle: !!m.handle }),
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "reader" });

    const writer = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        write: async (m) => {
          const { readerId } = m.data as { readerId: string };
          const result = await ctx.write("payload", { x: 1 }, { share: [readerId] });
          self.send("wrote", { ok: result.isOk });
        },
        _: (m) => self.send("error", { reason: m.msg }),
      });
    }, { name: "writer" });

    const received = new Promise<Message>((resolve) => {
      reader.subscribe((m) => { if (m.msg === "read") resolve(m); });
    });

    writer.receive("write", { readerId: reader.id });
    const m = await received;
    const payload = m.data as { hasHandle: boolean; from: ActorAddress };

    expect(payload.hasHandle).toBe(true);
    expect(payload.from).toEqual(writer.address);

    await sup.shutdown();
  });

  it("DOWN notifications carry the dead actor's address", async () => {
    const sup = createSup();
    const target = sup.spawn(() => {}, { name: "target" });
    const watcher = sup.spawn(() => {}, { name: "watcher" });

    const down = new Promise<Message>((resolve) => {
      watcher.subscribe((m) => { if (m.msg === "DOWN") resolve(m); });
    });

    watcher.monitor(target.address);
    sup.stop(target.id);

    const m = await down;
    expect((m.data as { address: ActorAddress }).address).toEqual(target.address);
    expect(m.from).toEqual({ node: sup.node, actor: "__system__" });

    await sup.shutdown();
  });
});
