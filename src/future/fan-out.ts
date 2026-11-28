/**
 * Distributed fan-out — one request per target, ordered outcomes, originator-side
 * reduction. Shared by main-thread, local, and worker callers so the algorithm
 * (and its ordering/concurrency semantics) exists exactly once.
 * @module fan-out
 */

import type { Result } from "slang-ts";
import type {
  ActorAddress,
  ActorError,
  ActorErrorCode,
  ActorRef,
  FanOutEntry,
  FanOutOptions,
  FanOutReport,
  Message,
} from "./types";

type Target = ActorRef | ActorAddress;

export type FanOutRequest = (
  target: Target,
  data: unknown,
  index: number,
) => Promise<Result<Message, ActorErrorCode>>;

function normalizeConcurrency(value: number | undefined, total: number): number {
  if (value === undefined) return Math.max(1, total);
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(`fanOut: concurrency must be a positive integer, got ${String(value)}`);
  }
  return Math.min(value, Math.max(1, total));
}

function errorOf(result: { readonly error: string; readonly raw?: unknown }): ActorError {
  const detail = result.raw as { readonly message?: string } | undefined;
  return { code: result.error as ActorErrorCode, message: detail?.message ?? result.error };
}

/** Run the fan-out. Target failures are captured per entry, never thrown. */
export async function runFanOut<R>(params: {
  readonly targets: readonly Target[];
  readonly request: FanOutRequest;
  readonly options?: FanOutOptions<R>;
}): Promise<FanOutReport<R>> {
  const { targets, request, options } = params;
  const total = targets.length;
  const concurrency = normalizeConcurrency(options?.concurrency, total);
  const results: FanOutEntry[] = new Array(total);

  let cursor = 0;
  const worker = async (): Promise<void> => {
    while (true) {
      const index = cursor++;
      if (index >= total) return;

      const target = targets[index]!;
      let data: unknown;
      try {
        data = options?.dataFor ? options.dataFor(target, index) : options?.data;
      } catch (error) {
        results[index] = {
          index,
          ok: false,
          error: { code: "delivery_failed", message: error instanceof Error ? error.message : String(error) },
        };
        continue;
      }

      try {
        const result = await request(target, data, index);
        results[index] = result.isOk
          ? { index, ok: true, reply: result.value }
          : { index, ok: false, error: errorOf(result) };
      } catch (error) {
        results[index] = {
          index,
          ok: false,
          error: { code: "delivery_failed", message: error instanceof Error ? error.message : String(error) },
        };
      }
    }
  };

  await Promise.all(Array.from({ length: Math.min(concurrency, total) }, () => worker()));

  const entries = results.filter((entry) => entry !== undefined);
  const fulfilled = entries.filter((entry) => entry.ok).length;
  const failed = entries.length - fulfilled;
  let reduced: R | undefined;
  let hasReduced = false;
  let reduceError: ActorError | undefined;

  if (options?.reduce && fulfilled > 0) {
    const replies = entries.filter((entry) => entry.ok && entry.reply).map((entry) => entry.reply!);
    try {
      reduced = options.reduce(replies);
      hasReduced = true;
    } catch (error) {
      reduceError = {
        code: "delivery_failed",
        message: error instanceof Error ? error.message : String(error),
      };
    }
  }

  return {
    results: entries,
    fulfilled,
    failed,
    ...(hasReduced ? { reduced } : {}),
    ...(reduceError ? { reduceError } : {}),
  };
}
