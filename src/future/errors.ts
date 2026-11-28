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

/** Successful send result (message routed to a live queue). */
export function actorOk(): ActorSendResult {
  return Ok(undefined) as ActorSendResult;
}
