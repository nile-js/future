/**
 * Phase 7 — capabilities: resource authority, share/transfer/extend.
 */

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { safeTry } from "slang-ts";
import { createCapability, createSupervisor, match } from "../../index";
import type {
  ActorAddress,
  ActorContext,
  ActorRef,
  Capability,
  Message,
  ResourcesConfig,
  Supervisor,
} from "../../index";

const resources: ResourcesConfig = {
  db: {
    query: {
      input: z.object({}).passthrough(),
      output: z.any(),
      handler: (args) => ({ ok: true, args }),
    },
    release: () => {},
  },
};

function createSup(enforce = false): Supervisor {
  return createSupervisor({
    node: "a",
    maxActors: 20,
    resources,
    capabilities: { enforce },
  });
}

const callResource = async (ctx: ActorContext) => {
  const result = await safeTry(() => ctx.resources.db!.query!({ n: 1 }));
  return { ok: result.isOk, error: result.isErr ? result.error : undefined };
};

describe("capability enforcement", () => {
  it("allows resource calls when enforcement is off (default)", async () => {
    const sup = createSup(false);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      self.emit("result", await callResource(ctx));
    }, { name: "no-caps" });

    const result = new Promise<{ ok: boolean }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "result") resolve(m.data as { ok: boolean }); });
    });
    actor.receive("go");

    expect((await result).ok).toBe(true);
    await sup.shutdown();
  });

  it("denies without a capability when enforcement is on", async () => {
    const sup = createSup(true);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      self.emit("result", await callResource(ctx));
    }, { name: "no-caps" });

    const result = new Promise<{ ok: boolean; error?: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "result") resolve(m.data as { ok: boolean; error?: string }); });
    });
    actor.receive("go");

    const outcome = await result;
    expect(outcome.ok).toBe(false);
    expect(outcome.error).toContain("capability required");

    await sup.shutdown();
  });

  it("allows with a matching capability and consumes maxUses", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query"], maxUses: 1 });
    const actor = sup.spawn(async (self, _msg, ctx) => {
      const first = await callResource(ctx);
      const second = await callResource(ctx);
      self.emit("result", { first, second });
    }, { name: "capped", capabilities: [cap] });

    const result = new Promise<{ first: { ok: boolean }; second: { ok: boolean } }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "result") resolve(m.data as { first: { ok: boolean }; second: { ok: boolean } }); });
    });
    actor.receive("go");

    const outcome = await result;
    expect(outcome.first.ok).toBe(true);
    expect(outcome.second.ok).toBe(false);

    await sup.shutdown();
  });

  it("rejects expired capabilities", async () => {
    const sup = createSup(true);
    const expired: Capability = {
      id: "expired-cap",
      resource: "db",
      methods: ["query"],
      expiresAt: Date.now() - 1000,
      transferable: false,
      shareable: false,
    };
    const actor = sup.spawn(async (self, _msg, ctx) => {
      self.emit("result", await callResource(ctx));
    }, { name: "expired", capabilities: [expired] });

    const result = new Promise<{ ok: boolean }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "result") resolve(m.data as { ok: boolean }); });
    });
    actor.receive("go");

    expect((await result).ok).toBe(false);
    await sup.shutdown();
  });
});

describe("share, transfer, extend", () => {
  it("shares a capability so another actor can use it", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query"] });

    const receiver = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        go: async () => self.emit("result", await callResource(ctx)),
        _: () => {},
      });
    }, { name: "receiver" });

    const owner = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorRef } }, {
        share: async (m) => {
          const result = await ctx.capabilities.share(cap.id, m.data.to);
          self.emit("shared", { ok: result.isOk, error: result.isErr ? result.error : undefined });
        },
        _: () => {},
      });
    }, { name: "owner", capabilities: [cap] });

    const shared = new Promise<{ ok: boolean }>((resolve) => {
      owner.subscribe((m) => { if (m.msg === "shared") resolve(m.data as { ok: boolean }); });
    });
    owner.receive({ msg: "share", data: { to: receiver } });
    expect((await shared).ok).toBe(true);

    const used = new Promise<{ ok: boolean }>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "result") resolve(m.data as { ok: boolean }); });
    });
    receiver.receive({ msg: "go" });
    expect((await used).ok).toBe(true);

    await sup.shutdown();
  });

  it("transfers ownership away from the sender", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query"] });

    const receiver = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        go: async () => self.emit("result", await callResource(ctx)),
        _: () => {},
      });
    }, { name: "receiver" });

    const owner = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorRef } }, {
        transfer: async (m) => {
          const result = await ctx.capabilities.transfer(cap.id, m.data.to);
          self.emit("transferred", { ok: result.isOk, error: result.isErr ? result.error : undefined });
        },
        use: async () => self.emit("owner-use", await callResource(ctx)),
        _: () => {},
      });
    }, { name: "owner", capabilities: [cap] });

    const transferred = new Promise<{ ok: boolean }>((resolve) => {
      owner.subscribe((m) => { if (m.msg === "transferred") resolve(m.data as { ok: boolean }); });
    });
    owner.receive({ msg: "transfer", data: { to: receiver } });
    expect((await transferred).ok).toBe(true);

    const receiverUse = new Promise<{ ok: boolean }>((resolve) => {
      receiver.subscribe((m) => { if (m.msg === "result") resolve(m.data as { ok: boolean }); });
    });
    receiver.receive({ msg: "go" });
    expect((await receiverUse).ok).toBe(true);

    const ownerUse = new Promise<{ ok: boolean }>((resolve) => {
      owner.subscribe((m) => { if (m.msg === "owner-use") resolve(m.data as { ok: boolean }); });
    });
    owner.receive({ msg: "use" });
    expect((await ownerUse).ok).toBe(false);

    await sup.shutdown();
  });

  it("cannot mint extra uses through extension", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query"], maxUses: 2 });

    const actor = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        first: async () => self.emit("first", await callResource(ctx)),
        extend: async () => {
          const result = await ctx.capabilities.extend(cap.id, {});
          self.emit("extended", { ok: result.isOk, maxUses: result.isOk ? result.value.maxUses : undefined });
        },
        twice: async () => {
          const one = await callResource(ctx);
          const two = await callResource(ctx);
          self.emit("twice", { one: one.ok, two: two.ok });
        },
        _: () => {},
      });
    }, { name: "budget", capabilities: [cap] });

    const next = <T>(name: string) => new Promise<T>((resolve) => {
      actor.subscribe((m) => { if (m.msg === name) resolve(m.data as T); });
    });

    const first = next<{ ok: boolean }>("first");
    actor.receive({ msg: "first" });
    expect((await first).ok).toBe(true);

    const extended = next<{ ok: boolean; maxUses?: number }>("extended");
    actor.receive({ msg: "extend" });
    expect(await extended).toEqual({ ok: true, maxUses: 1 });

    const twice = next<{ one: boolean; two: boolean }>("twice");
    actor.receive({ msg: "twice" });
    expect(await twice).toEqual({ one: true, two: false });

    await sup.shutdown();
  });

  it("extends monotonically and rejects widening", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query", "insert"] });

    const actor = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string }, {
        narrow: async () => {
          const result = await ctx.capabilities.extend(cap.id, { methods: ["query"] });
          self.emit("narrowed", {
            ok: result.isOk,
            methods: result.isOk ? result.value.methods : undefined,
          });
        },
        widen: async () => {
          const result = await ctx.capabilities.extend(cap.id, { methods: ["delete"] });
          self.emit("widened", { ok: result.isOk, code: result.isErr ? result.error : undefined });
        },
        _: () => {},
      });
    }, { name: "extender", capabilities: [cap] });

    const narrowed = new Promise<{ ok: boolean; methods?: readonly string[] }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "narrowed") resolve(m.data as { ok: boolean; methods?: readonly string[] }); });
    });
    actor.receive({ msg: "narrow" });
    expect(await narrowed).toEqual({ ok: true, methods: ["query"] });

    const widened = new Promise<{ ok: boolean; code?: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "widened") resolve(m.data as { ok: boolean; code?: string }); });
    });
    actor.receive({ msg: "widen" });
    expect(await widened).toEqual({ ok: false, code: "auth_failed" });

    await sup.shutdown();
  });

  it("rejects non-shareable, non-transferable, and remote targets", async () => {
    const sup = createSup(true);
    const closed = createCapability({ resource: "db", shareable: false, transferable: false });
    const open = createCapability({ resource: "db" });
    const other = sup.spawn(() => {}, { name: "other" });

    const actor = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorRef } }, {
        share: async (m) => {
          const result = await ctx.capabilities.share(closed.id, m.data.to);
          self.emit("share", { code: result.isErr ? result.error : "ok" });
        },
        transfer: async (m) => {
          const result = await ctx.capabilities.transfer(closed.id, m.data.to);
          self.emit("transfer", { code: result.isErr ? result.error : "ok" });
        },
        remote: async () => {
          const remote: ActorAddress = { node: "elsewhere", actor: "x" };
          const result = await ctx.capabilities.share(open.id, remote);
          self.emit("remote", { code: result.isErr ? result.error : "ok" });
        },
        _: () => {},
      });
    }, { name: "holder", capabilities: [closed, open] });

    const outcome = (msg: string) => new Promise<{ code: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === msg) resolve(m.data as { code: string }); });
    });

    actor.receive({ msg: "share", data: { to: other } });
    expect(await outcome("share")).toEqual({ code: "auth_failed" });

    actor.receive({ msg: "transfer", data: { to: other } });
    expect(await outcome("transfer")).toEqual({ code: "auth_failed" });

    actor.receive({ msg: "remote" });
    expect(await outcome("remote")).toEqual({ code: "cluster_mismatch" });

    await sup.shutdown();
  });
});

describe("worker capabilities", () => {
  it("enforces resources and supports extend from a worker", async () => {
    const sup = createSup(true);
    const cap = createCapability({ resource: "db", methods: ["query", "insert"] });
    const actor = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data?: { capabilityId: string } }, {
        use: async () => {
          try {
            await ctx.resources.db!.query!({ n: 1 });
            self.emit("use", { ok: true });
          } catch (error) {
            self.emit("use", { ok: false, error: error instanceof Error ? error.message : String(error) });
          }
        },
        extend: async (m) => {
          const result = await ctx.capabilities.extend(m.data!.capabilityId, { methods: ["query"] });
          self.emit("extend", { ok: result.isOk, methods: result.isOk ? result.value.methods : undefined });
        },
        _: () => {},
      });
    }, { name: "worker-caps", mode: "worker", capabilities: [cap] });

    const use = new Promise<{ ok: boolean }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "use") resolve(m.data as { ok: boolean }); });
    });
    actor.receive({ msg: "use" });
    expect((await use).ok).toBe(true);

    const extended = new Promise<{ ok: boolean; methods?: readonly string[] }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "extend") resolve(m.data as { ok: boolean; methods?: readonly string[] }); });
    });
    actor.receive({ msg: "extend", data: { capabilityId: cap.id } });
    expect(await extended).toEqual({ ok: true, methods: ["query"] });

    await sup.shutdown();
  });
});
