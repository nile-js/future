import { describe, expect, it } from "bun:test";
import { createSupervisor } from "../../index";
import { defaultMaxActors, MAX_ACTORS_OPTIONS, resolveMaxActors } from "../../src/future/limits";

describe("actor caps", () => {
  it("allows only the CPU tiers", () => {
    expect(MAX_ACTORS_OPTIONS).toEqual([2, 4, 8, 16, 32]);
    expect(resolveMaxActors(2)).toBe(2);
    expect(resolveMaxActors(32)).toBe(32);
    expect(() => resolveMaxActors(10)).toThrow(/maxActors must be one of/);
    expect(() => resolveMaxActors(64)).toThrow(/maxActors must be one of/);
  });

  it("defaults to machine parallelism rounded up to a tier", () => {
    expect(defaultMaxActors(1)).toBe(2);
    expect(defaultMaxActors(2)).toBe(2);
    expect(defaultMaxActors(4)).toBe(4);
    expect(defaultMaxActors(5)).toBe(8);
    expect(defaultMaxActors(17)).toBe(32);
    expect(defaultMaxActors(64)).toBe(32);
  });

  it("rejects an explicit cap outside the tiers at supervisor creation", () => {
    expect(() => createSupervisor({ maxActors: 10 as never })).toThrow(/maxActors must be one of/);
  });
});
