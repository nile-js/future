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
    maxActors: 20,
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

  it("link/monitor/terminate accept addresses", async () => {
    const sup = createSup();
    const a = sup.spawn(() => {}, { name: "a" });
    const b = sup.spawn(() => {}, { name: "b" });

    a.link(b.address);
    a.terminate();
    await wait(20);

    expect(b.getDiagnostics().isOk).toBe(false);

    await sup.shutdown();
  });

  it("self.address matches the ref address", async () => {
    const sup = createSup();
    const actor = sup.spawn((self) => self.emit("addr", { address: self.address }), { name: "selfish" });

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
      match(msg as Message, {
        ping: (m) => self.emit("received", { data: m.data, from: m.from }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "receiver" });

    const sender = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "ping", { n: 1 });
          self.emit("sent", { ok: result.isOk });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "sender" });

    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "received") resolve(m); });
    });

    sender.receive({ msg: "go", data: { to: receiver.address } });
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };

    expect(payload.data).toEqual({ n: 1 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("supervisor.send delivers from the main-thread address", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg as Message, {
        hello: (m) => self.emit("got", { from: m.from, data: m.data }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "inbox" });

    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "got") resolve(m); });
    });

    const sent = await sup.send(receiver.address, "hello", { x: 1 });
    expect(sent.isOk).toBe(true);

    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ x: 1 });
    expect(payload.from).toEqual(MAIN_THREAD_ADDRESS(sup.node));

    await sup.shutdown();
  });

  it("local actor sends to a worker actor", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg as Message, {
        ping: (m) => self.emit("pong", { from: m.from, data: m.data }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "worker-receiver", mode: "worker" });

    const sender = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "ping", { n: 2 });
          self.emit("sent", { ok: result.isOk });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "local-sender" });

    const sent = new Promise<boolean>((resolve) => {
      sender.subscribe((m) => { if (m.msg === "sent") resolve((m.data as { ok: boolean }).ok); });
    });
    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    sender.receive({ msg: "go", data: { to: receiver.address } });

    expect(await sent).toBe(true);
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ n: 2 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("worker actor sends to a local actor", async () => {
    const sup = createSup();
    const receiver = sup.spawn((self, msg) => {
      match(msg as Message, {
        ping: (m) => self.emit("pong", { from: m.from, data: m.data }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "local-receiver" });

    const sender = sup.spawn((self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress } }, {
        go: async (m) => {
          const result = await ctx.send(m.data.to, "ping", { n: 3 });
          self.emit("sent", { ok: result.isOk, error: result.isErr ? result.error : undefined });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "worker-sender", mode: "worker" });

    const sent = new Promise<{ ok: boolean; error?: string }>((resolve) => {
      sender.subscribe((m) => {
        if (m.msg === "sent") resolve(m.data as { ok: boolean; error?: string });
      });
    });
    const received = new Promise<Message>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "pong") resolve(m); });
    });

    sender.receive({ msg: "go", data: { to: receiver.address } });

    const result = await sent;
    expect(result).toEqual({ ok: true, error: undefined });
    const m = await received;
    const payload = m.data as { data: unknown; from: ActorAddress };
    expect(payload.data).toEqual({ n: 3 });
    expect(payload.from).toEqual(sender.address);

    await sup.shutdown();
  });

  it("returns Err for unknown and terminated addresses", async () => {
    const sup = createSup();
    const actor = sup.spawn(() => {}, { name: "short-lived" });

    const unknown = await sup.send({ node: sup.node, actor: "nope" }, "x");
    expect(unknown.isErr).toBe(true);
    if (unknown.isErr) expect(unknown.error).toBe("unknown_address");

    sup.terminateActor(actor.address);
    const terminated = await sup.send(actor.address, "x");
    expect(terminated.isErr).toBe(true);
    if (terminated.isErr) expect(terminated.error).toBe("unknown_address");

    await sup.shutdown();
  });

  it("returns Err for foreign nodes until Phase 4", async () => {
    const sup = createSup("node-a");
    const actor = sup.spawn(() => {}, { name: "local-only" });

    const result = await sup.send({ node: "node-b", actor: actor.address.actor }, "x");
    expect(result.isErr).toBe(true);
    if (result.isErr) {
      expect(result.error).toBe("foreign_node");
      expect(result.raw?.message).toContain("Phase 4");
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
      match(msg as Message, {
        boom: () => { throw new Error("boom"); },
        who: () => self.emit("alive", { id: self.id }),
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

    actor.receive({ msg: "boom" });

    const deadline = Date.now() + 3000;
    while (Date.now() < deadline && !alive.some((a) => a.id !== oldId)) {
      await sup.send(address, "who");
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
      match(msg as Message, {
        payload: (m) => self.emit("read", { from: m.from, hasHandle: !!m.handle }),
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "reader" });

    const writer = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { readerId: string } }, {
        write: async (m) => {
          const result = await ctx.write({
            msg: "payload",
            type: "json",
            data: ctx.fmt.encode({ x: 1 }),
            share: [m.data.readerId],
          });
          self.emit("wrote", { ok: result.isOk });
        },
        _: (m) => self.emit("error", { reason: m.msg }),
      });
    }, { name: "writer" });

    const received = new Promise<Message>((resolve) => {
      reader.subscribe((m) => { if (m.msg === "read") resolve(m); });
    });

    writer.receive({ msg: "write", data: { readerId: reader.id } });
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
    sup.terminateActor(target.id);

    const m = await down;
    expect((m.data as { address: ActorAddress }).address).toEqual(target.address);
    expect(m.from).toEqual({ node: sup.node, actor: "__system__" });

    await sup.shutdown();
  });
});
