/**
 * SQLite-backed actor state (opt-in, JSON values, name-scoped).
 */

import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createStore, createSupervisor } from "../../index";
import type { Store, Supervisor } from "../../index";

function createSup(store?: Store): Supervisor {
  return createSupervisor({ node: "a", store, maxActors: 32 });
}

describe("actor state", () => {
  it("sets, gets, lists, and deletes from an actor", async () => {
    const store = createStore({ path: ":memory:" });
    const sup = createSup(store);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      const set = await ctx.state.set("count", 1);
      const got = await ctx.state.get("count");
      const keys = await ctx.state.keys();
      await ctx.state.delete("count");
      const after = await ctx.state.get("count");
      self.send("state", {
        set: set.isOk,
        got: got.isOk ? got.value : "error",
        keys: keys.isOk ? keys.value : [],
        after: after.isOk ? after.value : "error",
      });
    }, { name: "keeper" });

    const result = new Promise<{ set: boolean; got: unknown; keys: readonly string[]; after: unknown }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "state") resolve(m.data as never); });
    });
    actor.receive("go");

    expect(await result).toEqual({ set: true, got: 1, keys: ["count"], after: undefined });

    await sup.shutdown();
    store.close();
  });

  it("namespaces state per actor address", async () => {
    const store = createStore({ path: ":memory:" });
    const sup = createSup(store);

    const make = (name: string) => sup.spawn(async (self, msg, ctx) => {
      await ctx.state.set("shared", msg.data);
      const got = await ctx.state.get("shared");
      self.send("value", got.isOk ? got.value : "error");
    }, { name });

    const first = make("one");
    const second = make("two");

    const read = (actor: typeof first) => new Promise<unknown>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "value") resolve(m.data); });
    });
    const one = read(first);
    const two = read(second);
    first.receive("set", 1);
    second.receive("set", 2);

    expect(await one).toBe(1);
    expect(await two).toBe(2);

    await sup.shutdown();
    store.close();
  });

  it("works from a worker actor", async () => {
    const store = createStore({ path: ":memory:" });
    const sup = createSup(store);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      const set = await ctx.state.set("worker", { n: 7 });
      const got = await ctx.state.get("worker");
      self.send("state", {
        ok: set.isOk && got.isOk,
        value: got.isOk ? got.value : undefined,
        keys: (await ctx.state.keys()).isOk ? "yes" : "no",
      });
    }, { name: "worker-state" });

    const result = new Promise<{ ok: boolean; value?: unknown; keys: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "state") resolve(m.data as never); });
    });
    actor.receive("go");

    expect(await result).toEqual({ ok: true, value: { n: 7 }, keys: "yes" });

    await sup.shutdown();
    store.close();
  });

  it("returns STORE_UNAVAILABLE without a configured store", async () => {
    const sup = createSup();
    const actor = sup.spawn(async (self, _msg, ctx) => {
      const got = await ctx.state.get("x");
      self.send("state", { category: got.isErr ? got.category : "ok" });
    }, { name: "no-store" });

    const result = new Promise<{ category: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "state") resolve(m.data as { category: string }); });
    });
    actor.receive("go");

    expect(await result).toEqual({ category: "STORE_UNAVAILABLE" });
    await sup.shutdown();
  });

  it("rejects non-JSON values with DELIVERY_FAILED", async () => {
    const store = createStore({ path: ":memory:" });
    const sup = createSup(store);
    const actor = sup.spawn(async (self, _msg, ctx) => {
      const cyclic: Record<string, unknown> = {};
      cyclic.self = cyclic;
      const result = await ctx.state.set("bad", cyclic);
      self.send("state", { category: result.isErr ? result.category : "ok" });
    }, { name: "bad-state" });

    const result = new Promise<{ category: string }>((resolve) => {
      actor.subscribe((m) => { if (m.msg === "state") resolve(m.data as { category: string }); });
    });
    actor.receive("go");

    expect(await result).toEqual({ category: "DELIVERY_FAILED" });

    await sup.shutdown();
    store.close();
  });
});

describe("recovery", () => {
  it("restores named actor state across a supervisor restart", async () => {
    const dir = mkdtempSync(join(tmpdir(), "future-store-"));
    const path = join(dir, "state.db");

    const store1 = createStore({ path });
    const sup1 = createSup(store1);
    const writer = sup1.spawn(async (self, _msg, ctx) => {
      const result = await ctx.state.set("counter", 5);
      self.send("saved", { ok: result.isOk });
    }, { name: "counter" });

    const saved = new Promise<boolean>((resolve) => {
      writer.subscribe((m) => { if (m.msg === "saved") resolve((m.data as { ok: boolean }).ok); });
    });
    writer.receive("go");
    expect(await saved).toBe(true);

    await sup1.shutdown();
    store1.close();

    const store2 = createStore({ path });
    const sup2 = createSup(store2);
    const reader = sup2.spawn(async (self, _msg, ctx) => {
      const got = await ctx.state.get("counter");
      self.send("restored", { value: got.isOk ? got.value : "error" });
    }, { name: "counter" });

    const restored = new Promise<unknown>((resolve) => {
      reader.subscribe((m) => { if (m.msg === "restored") resolve((m.data as { value: unknown }).value); });
    });
    reader.receive("go");

    expect(await restored).toBe(5);

    await sup2.shutdown();
    store2.close();
    rmSync(dir, { recursive: true, force: true });
  });

  it("keeps the store usable after supervisor shutdown (user-owned)", async () => {
    const store = createStore({ path: ":memory:" });
    const sup = createSup(store);
    await sup.shutdown();

    store.set("probe", { ok: true });
    expect(store.get<{ ok: boolean }>("probe")).toEqual({ ok: true });
    store.close();
  });
});
