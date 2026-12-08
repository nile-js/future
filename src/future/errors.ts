/**
 * Slang-aligned Result helpers for @nilejs/future.
 *
 * Every failure carries:
 * - `.error`: plain-English human message (never a raw code or stack dump)
 * - `.category`: stable UPPER_SNAKE_CASE string category for branching
 * - `.raw`: non-enumerable diagnostic payload for logs
 * @module errors
 */

import { Err, Ok } from "slang-ts";
import type { FutureError, FutureErrorCategory, FutureResult } from "./types";

/** Create a typed failure Result with human `.error`, branchable `.category`, and `.raw`. */
export function actorFail<T>(category: FutureErrorCategory, message: string): FutureResult<T> {
  const detail: FutureError = { category, message };
  const err = Err(message, detail) as unknown as FutureResult<T> & { category?: FutureErrorCategory };
  Object.defineProperty(err, "category", {
    value: category,
    enumerable: true,
    configurable: false,
    writable: false,
  });
  return err;
}

/** Create a failed void Result (delivery/control acknowledgment). */
export function actorErr(category: FutureErrorCategory, message: string): FutureResult<void> {
  return actorFail<void>(category, message);
}

const CACHED_OK_VOID: FutureResult<void> = Object.freeze(Ok(undefined) as FutureResult<void>);

/** Return a successful void Result (delivery/control acknowledgment). */
export function actorOk(): FutureResult<void> {
  return CACHED_OK_VOID;
}

/** Extract a structured `FutureError` from any failed `FutureResult`. */
export function toFutureError(result: {
  readonly error: string;
  readonly category?: FutureErrorCategory;
  readonly raw?: unknown;
}): FutureError {
  const detail = result.raw as Partial<FutureError> | undefined;
  const category = result.category ?? detail?.category ?? "DELIVERY_FAILED";
  const message = typeof result.error === "string" && result.error.length > 0
    ? result.error
    : detail?.message ?? "Operation failed";
  return { category, message };
}
