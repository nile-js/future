/**
 * Unit + worker-scope tests for unified `match()` (Result, Option, and Message).
 */

import { describe, expect, it } from "bun:test";
import { Err, Ok, createSupervisor, match, option } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("match()", () => {
  it("dispatches on Result (Ok / Err) without colliding with slang-ts", () => {
    const ok = match(Ok(21), {
      Ok: (v) => v.value * 2,
      Err: () => -1,
    });
    const err = match(Err("nope"), {
      Ok: () => "ok",
      Err: (e) => `failed: ${e.error}`,
    });
    expect(ok).toBe(42);
    expect(err).toBe("failed: nope");
  });

  it("dispatches on Option (Some / None)", () => {
    const some = match(option("Ada"), {
      Some: (v) => `hi ${v.value}`,
      None: () => "guest",
    });
    const none = match(option<string>(null), {
      Some: (v) => `hi ${v.value}`,
      None: () => "guest",
    });
    expect(some).toBe("hi Ada");
    expect(none).toBe("guest");
  });

  it("dispatches on msg tag and passes the full message", () => {
    const out = match({ msg: "task", data: 21 } as { msg: string; data?: number }, {
      task: (m) => (m.data as number) * 2,
      _: () => -1,
    });
    expect(out).toBe(42);
  });

  it("falls through to _ on unknown tags", () => {
    const seen: string[] = [];
    const out = match({ msg: "bogus" }, {
      task: () => "task",
      _: (m) => { seen.push((m as { msg: string }).msg); return "unknown"; },
    });
    expect(out).toBe("unknown");
    expect(seen).toEqual(["bogus"]);
  });

  it("falls through to _ on tagless messages instead of throwing", () => {
    const out = match({ data: 1 } as { msg?: string }, {
      task: () => "task",
      _: () => "fallback",
    });
    expect(out).toBe("fallback");
    expect(match({} as { msg?: string }, { _: () => "nil" })).toBe("nil");
  });

  it("supports number tags like matchAll key semantics", () => {
    const out = match({ msg: 404 } as { msg: number }, {
      "404": () => "not-found",
      _: () => "other",
    });
    expect(out).toBe("not-found");
  });

  it("throws without a _ fallback (exhaustiveness enforced)", () => {
    expect(() => match({ msg: "task" }, { task: () => 1, _: undefined as never })).toThrow(
      "Non-exhaustive match",
    );
  });

  it("bare match + ctx.match work inside serialized worker callbacks", async () => {
    const sup = createSupervisor({
      maxActors: 32,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
    });
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg, {
        task: (m) => self.send("result", { value: (m.data as number) * 2 }),
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
      ctx.match({ msg: "ping" }, {
        ping: () => self.send("result", { value: "ctx-ok" }),
        _: (m) => self.send("error", { reason: `unknown message: ${m.msg}` }),
      });
    });

    const seen: unknown[] = [];
    const errors: unknown[] = [];
    const skipped: string[] = [];
    a.subscribe((msg) => {
      match(msg, {
        result: (m) => seen.push((m.data as { value: unknown }).value),
        error: (m) => errors.push((m.data as { reason: string }).reason),
        _: (u) => skipped.push(u.msg),
      });
    });
    a.receive("task", 21);
    a.receive("bogus");
    await wait(800);

    expect(seen).toContain(42);
    expect(seen).toContain("ctx-ok");
    expect(errors).toEqual(["unknown message: bogus"]);
    expect(skipped).toEqual([]);

    await sup.shutdown();
  });
});
