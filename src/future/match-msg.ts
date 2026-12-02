/**
 * Unified `match` for @nilejs/future and re-exported `slang-ts` wrappers.
 *
 * Dispatches seamlessly across:
 * - `Result<T, E>` (`{ Ok, Err }`) — delegates to slang-ts `match`
 * - `Option<T>` (`{ Some, None }`) — delegates to slang-ts `match`
 * - `Message` (`{ tag: (m) => ..., _: (m) => ... }`) — dispatches on `msg.msg`
 *   with required `_` fallback, passing the full message to each arm.
 * @module match-msg
 */

import { match as slangMatch, matchAll } from "slang-ts";
import type { Err, Ok, Option, Result } from "slang-ts";
import type { MatchHandlers, MatchReturn } from "./types";

type MatchTag = string | number | boolean | symbol;

type SomeLike<T> = { readonly type: "Some"; readonly value: T; readonly isSome: true; readonly isNone: false };
type NoneLike = { readonly type: "None"; readonly isSome: false; readonly isNone: true };

function isMatchTag(tag: unknown): tag is MatchTag {
  const kind = typeof tag;
  return kind === "string" || kind === "number" || kind === "boolean" || kind === "symbol";
}

function isResultLike(value: unknown): value is Result<unknown, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const rec = value as Record<string, unknown>;
  return (rec.type === "Ok" || rec.type === "Err") && typeof rec.isOk === "boolean" && typeof rec.isErr === "boolean";
}

function isOptionLike(value: unknown): value is Option<unknown> {
  if (typeof value !== "object" || value === null) return false;
  const rec = value as Record<string, unknown>;
  return (rec.type === "Some" || rec.type === "None") && typeof rec.isSome === "boolean" && typeof rec.isNone === "boolean";
}

/** Pattern-match a `Result` (`Ok` / `Err`). */
export function match<T, E, R>(
  value: Result<T, E>,
  handlers: {
    readonly Ok: ((v: Ok<T>) => R) | (() => R);
    readonly Err: ((e: Err<E>) => R) | (() => R);
  },
): R;
/** Pattern-match an `Option` (`Some` / `None`). */
export function match<T, R>(
  value: Option<T>,
  handlers: {
    readonly Some: ((v: SomeLike<T>) => R) | (() => R);
    readonly None: ((v: NoneLike) => R) | (() => R);
  },
): R;
/** Pattern-match a `Message` on its `.msg` tag (requires `_` fallback). */
export function match<M, P extends MatchHandlers<M>>(msg: M, handlers: P): MatchReturn<M, P>;
export function match(value: unknown, handlers: Record<string, (...args: never[]) => unknown>): unknown {
  if (isResultLike(value)) {
    return slangMatch(
      value as Result<unknown, unknown>,
      handlers as { Ok: (v: Ok<unknown>) => unknown; Err: (e: Err<unknown>) => unknown },
    );
  }
  if (isOptionLike(value)) {
    return slangMatch(
      value as Option<unknown>,
      handlers as Parameters<typeof slangMatch>[1] & { Some: (v: unknown) => unknown; None: (v: unknown) => unknown },
    );
  }

  const map = handlers as Record<string, (arg: unknown) => unknown>;
  const fallback = map._;
  if (typeof fallback !== "function") {
    throw new Error("Non-exhaustive match: a '_' fallback handler is required");
  }
  const tag = (value as { msg?: unknown } | null | undefined)?.msg;
  if (!isMatchTag(tag)) return fallback(value);
  const adapted: Record<string, () => unknown> = {};
  for (const [key, handler] of Object.entries(map)) {
    adapted[key] = () => handler(value);
  }
  return matchAll(tag, { ...adapted, _: () => fallback(value) });
}
