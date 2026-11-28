/**
 * Unit + worker-scope tests for future's `match(msg, handlers)` helper.
 * `match` reads the `msg` tag and delegates primitive-key dispatch to
 * slang-ts `matchAll`, passing the FULL message to the matched handler.
 * The `_` fallback is mandatory AND must explicitly handle unknown mail.
 */

import { describe, expect, it } from "bun:test";
import { createSupervisor, match } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("match()", () => {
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
      "Non-exhaustive match"
    );
  });

  it("bare match + ctx.match work inside serialized worker callbacks", async () => {
    const sup = createSupervisor({
      maxActors: 10,
      memory: { poolSize: 2, boxSize: 1024 },
      timeouts: { defaultLeaseMs: 5000 },
    });
    // Worker mode on purpose: proves the injected bare-global + ctx.match
    // (a local run would resolve `match` via test-file closure instead).
    const a = sup.spawn(async (self, msg, ctx) => {
      match(msg as { msg: string; data?: number }, {
        task: (m) => self.emit("result", { value: (m.data as number) * 2 }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
      ctx.match({ msg: "ping" }, {
        ping: () => self.emit("result", { value: "ctx-ok" }),
        _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
      });
    }, { mode: "worker" });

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
    a.receive({ msg: "task", data: 21 });
    a.receive({ msg: "bogus" });
    await wait(800);

    expect(seen).toContain(42);
    expect(seen).toContain("ctx-ok");
    expect(errors).toEqual(["unknown message: bogus"]);
    expect(skipped).toEqual([]);

    await sup.shutdown();
  });
});
