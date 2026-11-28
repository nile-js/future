/**
 * Phase 7 — capabilities: resource authority, share/transfer/extend.
 * Actor bodies are serialized into workers; helpers live inside the body.
 */

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { createCapability, createSupervisor, match } from "../../index";
import type {
  ActorAddress,
  Capability,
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
    maxActors: 32,
    resources,
    capabilities: { enforce },
  });
}

describe("capability enforcement", () => {
  it("allows resource calls when enforcement is off (default)", async () => {
    const sup = createSup(false);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      try {
        await ctx.resources.db!.query!({ n: 1 });
        self.emit("result", { ok: true });
      } catch (error) {
        self.emit("result", { ok: false, error: error instanceof Error ? error.message : String(error) });
      }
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
      try {
        await ctx.resources.db!.query!({ n: 1 });
        self.emit("result", { ok: true });
      } catch (error) {
        self.emit("result", { ok: false, error: error instanceof Error ? error.message : String(error) });
      }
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
      const call = async () => {
        try {
          await ctx.resources.db!.query!({ n: 1 });
          return { ok: true };
        } catch (error) {
          return { ok: false, error: error instanceof Error ? error.message : String(error) };
        }
      };
      const first = await call();
      const second = await call();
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
      try {
        await ctx.resources.db!.query!({ n: 1 });
        self.emit("result", { ok: true });
      } catch {
        self.emit("result", { ok: false });
      }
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
        go: async () => {
          try {
            await ctx.resources.db!.query!({ n: 1 });
            self.emit("result", { ok: true });
          } catch (error) {
            self.emit("result", { ok: false, error: error instanceof Error ? error.message : String(error) });
          }
        },
        _: () => {},
      });
    }, { name: "receiver" });

    const owner = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data: { to: ActorAddress; capId: string } }, {
        share: async (m) => {
          const result = await ctx.capabilities.share(m.data.capId, m.data.to);
          self.emit("shared", { ok: result.isOk, error: result.isErr ? result.error : undefined });
        },
        _: () => {},
      });
    }, { name: "owner", capabilities: [cap] });

    const shared = new Promise<{ ok: boolean }>((resolve) => {
      owner.subscribe((m) => { if (m.msg === "shared") resolve(m.data as { ok: boolean }); });
    });
    owner.receive({ msg: "share", data: { to: receiver.address, capId: cap.id } });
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
        go: async () => {
          try {
            await ctx.resources.db!.query!({ n: 1 });
            self.emit("result", { ok: true });
          } catch (error) {
            self.emit("result", { ok: false, error: error instanceof Error ? error.message : String(error) });
          }
        },
        _: () => {},
      });
    }, { name: "receiver" });

    const owner = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data?: { to: ActorAddress; capId: string } }, {
        transfer: async (m) => {
          const result = await ctx.capabilities.transfer(m.data!.capId, m.data!.to);
          self.emit("transferred", { ok: result.isOk, error: result.isErr ? result.error : undefined });
        },
        use: async () => {
          try {
            await ctx.resources.db!.query!({ n: 1 });
            self.emit("owner-use", { ok: true });
          } catch (error) {
            self.emit("owner-use", { ok: false, error: error instanceof Error ? error.message : String(error) });
          }
        },
        _: () => {},
      });
    }, { name: "owner", capabilities: [cap] });

    const transferred = new Promise<{ ok: boolean }>((resolve) => {
      owner.subscribe((m) => { if (m.msg === "transferred") resolve(m.data as { ok: boolean }); });
    });
    owner.receive({ msg: "transfer", data: { to: receiver.address, capId: cap.id } });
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
      const call = async () => {
        try {
          await ctx.resources.db!.query!({ n: 1 });
          return { ok: true };
        } catch (error) {
          return { ok: false, error: error instanceof Error ? error.message : String(error) };
        }
      };
      match(msg as { msg: string; data?: { capId: string } }, {
        first: async () => self.emit("first", await call()),
        extend: async (m) => {
          const result = await ctx.capabilities.extend(m.data!.capId, {});
          self.emit("extended", { ok: result.isOk, maxUses: result.isOk ? result.value.maxUses : undefined });
        },
        twice: async () => {
          const one = await call();
          const two = await call();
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
    actor.receive({ msg: "extend", data: { capId: cap.id } });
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
      match(msg as { msg: string; data?: { capId: string } }, {
        narrow: async (m) => {
          const result = await ctx.capabilities.extend(m.data!.capId, { methods: ["query"] });
          self.emit("narrowed", {
            ok: result.isOk,
            methods: result.isOk ? result.value.methods : undefined,
          });
        },
        widen: async (m) => {
          const result = await ctx.capabilities.extend(m.data!.capId, { methods: ["delete"] });
          self.emit("widened", { ok: result.isOk, code: result.isErr ? result.error : undefined });
        },
        _: () => {},
      });
    }, { name: "extender", capabilities: [cap] });

    const narrowed = new Promise<{ ok: boolean; methods?: readonly string[] }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "narrowed") resolve(m.data as { ok: boolean; methods?: readonly string[] }); });
    });
    actor.receive({ msg: "narrow", data: { capId: cap.id } });
    expect(await narrowed).toEqual({ ok: true, methods: ["query"] });

    const widened = new Promise<{ ok: boolean; code?: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "widened") resolve(m.data as { ok: boolean; code?: string }); });
    });
    actor.receive({ msg: "widen", data: { capId: cap.id } });
    expect(await widened).toEqual({ ok: false, code: "auth_failed" });

    await sup.shutdown();
  });

  it("rejects non-shareable, non-transferable, and remote targets", async () => {
    const sup = createSup(true);
    const closed = createCapability({ resource: "db", shareable: false, transferable: false });
    const open = createCapability({ resource: "db" });
    const other = sup.spawn(() => {}, { name: "other" });

    const actor = sup.spawn(async (self, msg, ctx) => {
      match(msg as {
        msg: string;
        data?: { to: ActorAddress; closedId: string; openId: string };
      }, {
        share: async (m) => {
          const result = await ctx.capabilities.share(m.data!.closedId, m.data!.to);
          self.emit("share", { code: result.isErr ? result.error : "ok" });
        },
        transfer: async (m) => {
          const result = await ctx.capabilities.transfer(m.data!.closedId, m.data!.to);
          self.emit("transfer", { code: result.isErr ? result.error : "ok" });
        },
        remote: async (m) => {
          const remote: ActorAddress = { node: "elsewhere", actor: "x" };
          const result = await ctx.capabilities.share(m.data!.openId, remote);
          self.emit("remote", { code: result.isErr ? result.error : "ok" });
        },
        _: () => {},
      });
    }, { name: "holder", capabilities: [closed, open] });

    const outcome = (msg: string) => new Promise<{ code: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === msg) resolve(m.data as { code: string }); });
    });
    const data = { to: other.address, closedId: closed.id, openId: open.id };

    actor.receive({ msg: "share", data });
    expect(await outcome("share")).toEqual({ code: "auth_failed" });

    actor.receive({ msg: "transfer", data });
    expect(await outcome("transfer")).toEqual({ code: "auth_failed" });

    actor.receive({ msg: "remote", data });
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
    }, { name: "worker-caps", capabilities: [cap] });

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
