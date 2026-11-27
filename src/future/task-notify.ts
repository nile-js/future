/**
 * Shared settle-notification for actor-owned tasks (Phase 2).
 * Listens to a SuperPromise and auto-fires the self message — one
 * implementation used by local (supervisor) and worker (bootstrap) ctx,
 * instead of duplicating the listen/envelope/deliver logic per path.
 * Uses SuperPromise's own lifecycle (.then starts lazy executors, settle
 * arrives as Result) — no raw Promise construction.
 * @module task-notify
 */

import { safeTry } from "slang-ts";
import type { SuperPromise } from "slang-ts";
import type { TaskSettled } from "./types";

export function watchTaskSettlement(options: {
  /** Deliver the envelope to self — may throw (e.g. uncloneable worker value). */
  readonly send: (envelope: TaskSettled) => void;
  /** Called when delivery throws; the settle itself already happened. */
  readonly onUndeliverable: (name: string) => void;
  /** Called after settle (registry cleanup, etc.). */
  readonly onSettled: (name: string) => void;
}): {
  /** Attach settle-notification to a task; returns the same SuperPromise. */
  readonly watch: <T>(name: string, sp: SuperPromise<T>) => SuperPromise<T>;
} {
  const { send, onUndeliverable, onSettled } = options;

  const watch = <T>(name: string, sp: SuperPromise<T>): SuperPromise<T> => {
    sp.then((result) => {
      onSettled(name);
      const envelope: TaskSettled = result.isOk
        ? { name, ok: true, value: result.value }
        : { name, ok: false, error: result.error };
      const sent = safeTry(() => send(envelope));
      if (sent.isErr) onUndeliverable(name);
    });
    return sp;
  };

  return { watch };
}
