/**
 * Optional scheduler — timers plus node-cron for cron schedules that trigger
 * normal Future work. Deliberately separate from actors: scheduling is a
 * facility above the primitive, not part of actor identity.
 * @module scheduler
 */

import { randomUUID } from "node:crypto";
import { schedule, validate } from "node-cron";
import type { Scheduler, ScheduledJob } from "./types";

const DURATION_UNITS_MS: Readonly<Record<string, number>> = {
  ms: 1,
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
};

/** Parse a millisecond number or human duration string (`"500ms"`, `"5s"`, `"1m"`, `"2h"`, `"1d"`). */
function parseIntervalMs(interval: number | string): number {
  if (typeof interval === "number") {
    if (!Number.isFinite(interval) || interval < 1) {
      throw new RangeError(`scheduler.every: invalid interval ${String(interval)}`);
    }
    return interval;
  }
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)\s*$/i.exec(interval);
  if (!match) {
    throw new RangeError(`scheduler.every: invalid duration "${interval}" (use ms number or e.g. "500ms", "5s", "1m", "1h", "1d")`);
  }
  const ms = Number(match[1]) * DURATION_UNITS_MS[match[2]!.toLowerCase()]!;
  if (!Number.isFinite(ms) || ms < 1) {
    throw new RangeError(`scheduler.every: invalid interval ${interval}`);
  }
  return Math.round(ms);
}

/**
 * Optional scheduling facility above actors (timers + node-cron). Handlers may
 * trigger any Future work; scheduling is never part of actor identity.
 *
 * @example
 * const scheduler = createScheduler();
 * scheduler.every("1m", () => supervisor.send(worker, "tick"));
 * scheduler.cron("0 9 * * MON", () => supervisor.send(worker, "weekly"), {
 *   timezone: "America/New_York",
 * });
 */
export function createScheduler(): Scheduler {
  const jobs = new Map<string, ScheduledJob>();
  let stopped = false;

  function register(job: ScheduledJob): ScheduledJob {
    jobs.set(job.id, job);
    return job;
  }

  function remove(id: string): void {
    jobs.delete(id);
  }

  return Object.freeze({
    every: (interval, handler) => {
      if (stopped) throw new Error("Scheduler is stopped");
      const ms = parseIntervalMs(interval);
      const id = randomUUID();
      let timer: ReturnType<typeof setTimeout> | undefined;
      let cancelled = false;

      const run = async (): Promise<void> => {
        if (cancelled) return;
        try { await handler(); } catch { /* keep scheduled */ }
        if (!cancelled) timer = setTimeout(run, ms);
      };
      timer = setTimeout(run, ms);

      return register({
        id,
        kind: "every",
        cancel: () => {
          cancelled = true;
          if (timer) clearTimeout(timer);
          remove(id);
        },
      });
    },

    at: (when, handler) => {
      if (stopped) throw new Error("Scheduler is stopped");
      const target = typeof when === "number" ? when : when.getTime();
      if (!Number.isFinite(target)) throw new RangeError("scheduler.at: invalid date");
      const id = randomUUID();
      const timer = setTimeout(() => {
        remove(id);
        Promise.resolve().then(handler).catch(() => {});
      }, Math.max(0, target - Date.now()));
      timer.unref?.();

      return register({
        id,
        kind: "at",
        cancel: () => { clearTimeout(timer); remove(id); },
      });
    },

    cron: (expression, handler, options) => {
      if (stopped) throw new Error("Scheduler is stopped");
      if (!validate(expression)) throw new Error(`Invalid cron expression: ${expression}`);

      const id = randomUUID();
      const task = schedule(
        expression,
        () => { Promise.resolve().then(handler).catch(() => {}); },
        {
          noOverlap: true,
          ...(options?.timezone ? { timezone: options.timezone } : {}),
        },
      );
      task.unref();

      return register({
        id,
        kind: "cron",
        cancel: () => {
          void task.stop();
          void task.destroy();
          remove(id);
        },
      });
    },

    cancel: (id) => {
      const job = jobs.get(id);
      if (!job) return false;
      job.cancel();
      return true;
    },

    stop: () => {
      stopped = true;
      for (const job of [...jobs.values()]) job.cancel();
      jobs.clear();
    },

    size: () => jobs.size,
  });
}
