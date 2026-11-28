/**
 * Phase 9 — optional scheduler (timers + node-cron).
 */

import { describe, expect, it } from "bun:test";
import { createScheduler } from "../../index";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("scheduler timers", () => {
  it("runs every() repeatedly until cancelled", async () => {
    const scheduler = createScheduler();
    let count = 0;

    const job = scheduler.every(15, () => { count++; });
    await wait(70);
    job.cancel();
    const snapshot = count;

    expect(snapshot).toBeGreaterThanOrEqual(2);
    await wait(50);
    expect(count).toBe(snapshot);
    expect(scheduler.size()).toBe(0);

    scheduler.stop();
  });

  it("runs at() once, including past dates", async () => {
    const scheduler = createScheduler();
    let futureCount = 0;
    let pastCount = 0;

    scheduler.at(Date.now() + 25, () => { futureCount++; });
    scheduler.at(Date.now() - 1000, () => { pastCount++; });

    await wait(80);
    expect(futureCount).toBe(1);
    expect(pastCount).toBe(1);
    expect(scheduler.size()).toBe(0);

    scheduler.stop();
  });

  it("keeps running when a handler throws", async () => {
    const scheduler = createScheduler();
    let count = 0;

    const job = scheduler.every(10, () => {
      count++;
      throw new Error("boom");
    });
    await wait(45);
    job.cancel();

    expect(count).toBeGreaterThanOrEqual(2);
    scheduler.stop();
  });
});

describe("node-cron schedules", () => {
  it("validates, registers, and cancels cron jobs", () => {
    const scheduler = createScheduler();

    expect(() => scheduler.cron("not a cron", () => {})).toThrow(/cron/i);
    expect(() => scheduler.every(0, () => {})).toThrow(/interval/);

    const job = scheduler.cron("0 9 * * MON", () => {}, { timezone: "America/New_York" });
    expect(job.kind).toBe("cron");
    expect(scheduler.size()).toBe(1);

    expect(scheduler.cancel(job.id)).toBe(true);
    expect(scheduler.cancel(job.id)).toBe(false);
    expect(scheduler.size()).toBe(0);

    scheduler.stop();
    expect(() => scheduler.every(10, () => {})).toThrow(/stopped/);
  });

  it("fires on a seconds schedule and stops on cancel", async () => {
    const scheduler = createScheduler();
    let count = 0;

    const job = scheduler.cron("* * * * * *", () => { count++; });
    await wait(1200);
    expect(count).toBeGreaterThanOrEqual(1);

    job.cancel();
    const fired = count;
    await wait(1100);
    expect(count).toBe(fired);

    scheduler.stop();
  });

  it("stop() cancels all scheduled cron jobs", async () => {
    const scheduler = createScheduler();
    let count = 0;
    scheduler.cron("* * * * * *", () => { count++; });

    await wait(1100);
    expect(count).toBeGreaterThanOrEqual(1);

    scheduler.stop();
    const fired = count;
    await wait(1100);
    expect(count).toBe(fired);
    expect(scheduler.size()).toBe(0);
  });
});
