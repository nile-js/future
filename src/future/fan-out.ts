/**
 * Distributed fan-out — dispatches one message per target with bounded concurrency
 * and collects per-target delivery acknowledgments in input order.
 * Shared by main-thread and worker callers.
 * @module fan-out
 */

import { toFutureError } from "./errors";
import type {
  ActorAddress,
  ActorRef,
  FanOutEntry,
  FanOutOptions,
  FanOutReport,
  FutureResult,
} from "./types";

type Target = ActorRef | ActorAddress;

export type FanOutSender = (
  target: Target,
  data: unknown,
  index: number,
) => Promise<FutureResult<void>>;

function normalizeConcurrency(value: number | undefined, total: number): number {
  if (value === undefined) return Math.max(1, total);
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`fanOut: concurrency must be a positive integer, got ${String(value)}`);
  }
  return Math.min(value, Math.max(1, total));
}

/** Run the fan-out. Target delivery failures are captured per entry, never thrown. */
export async function runFanOut(params: {
  readonly data: unknown;
  readonly options: FanOutOptions;
  readonly send: FanOutSender;
}): Promise<FanOutReport> {
  const { data: sharedData, options, send } = params;
  const targets = options.to;
  const total = targets.length;
  const concurrency = normalizeConcurrency(options.concurrency, total);
  const results: FanOutEntry[] = new Array(total);

  let cursor = 0;
  const worker = async (): Promise<void> => {
    while (true) {
      const index = cursor++;
      if (index >= total) return;

      const target = targets[index]!;
      let payload: unknown;
      try {
        payload = options.dataFor ? options.dataFor(target, index) : sharedData;
      } catch (error) {
        results[index] = {
          index,
          ok: false,
          error: {
            category: "DELIVERY_FAILED",
            message: error instanceof Error ? error.message : String(error),
          },
        };
        continue;
      }

      try {
        const result = await send(target, payload, index);
        results[index] = result.isOk
          ? { index, ok: true }
          : { index, ok: false, error: toFutureError(result) };
      } catch (error) {
        results[index] = {
          index,
          ok: false,
          error: {
            category: "DELIVERY_FAILED",
            message: error instanceof Error ? error.message : String(error),
          },
        };
      }
    }
  };

  await Promise.all(Array.from({ length: Math.min(concurrency, total) }, () => worker()));

  const entries = results.filter((entry) => entry !== undefined);
  const fulfilled = entries.filter((entry) => entry.ok).length;
  const failed = entries.length - fulfilled;

  return { results: entries, fulfilled, failed };
}
