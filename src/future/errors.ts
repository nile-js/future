/**
 * Typed send failures over slang-ts `Result`, whose `Err` carries a string.
 * The code is the `error` value so callers can branch; the message is the
 * `raw` payload (slang keeps it non-enumerable).
 * @module errors
 */

import { Err, Ok } from "slang-ts";
import type { Result } from "slang-ts";
import type { ActorError, ActorErrorCode, ActorSendResult } from "./types";

/** Typed failure for any Result shape (send, envelope validation, …). */
export function actorFail<T>(
  code: ActorErrorCode,
  message: string,
): Result<T, ActorErrorCode> & { readonly raw?: ActorError } {
  return Err(code, { code, message }) as unknown as Result<T, ActorErrorCode> & { readonly raw?: ActorError };
}

/** Build a directed-send failure with a branchable code and a readable message. */
export function actorErr(code: ActorErrorCode, message: string): ActorSendResult {
  return actorFail<void>(code, message);
}

/**
 * Read the typed detail from any failed result. Slang's `Err` carries the code
 * string, so the readable message and code live on `raw`; use this instead of
 * reaching into `raw` by hand.
 */
export function describeActorError(result: {
  readonly error: string;
  readonly raw?: unknown;
}): ActorError {
  const detail = result.raw as ActorError | undefined;
  if (detail && typeof detail.code === "string" && typeof detail.message === "string") {
    return detail;
  }
  return { code: result.error as ActorErrorCode, message: result.error };
}

/** Successful send result (message routed to a live queue). */
export function actorOk(): ActorSendResult {
  return Ok(undefined) as ActorSendResult;
}
