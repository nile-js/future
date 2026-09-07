/**
 * Message-tag dispatch for @nilejs/future actors.
 *
 * slang-ts `matchAll` matches primitives only and throws on objects, so actor
 * callbacks (which receive message objects) dispatch through this wrapper: it
 * reads the `msg` tag and delegates primitive-key dispatch to `matchAll`,
 * passing the FULL message — not the tag — to the matched handler.
 *
 * A `_` fallback is required, mirroring `matchAll` exhaustiveness — and it must
 * EXPLICITLY handle unknown messages (log, reply with an error, dead-letter).
 * Silent `_: () => {}` arms hide protocol bugs; every actor owns its unknown mail.
 * Non-tagged or tagless messages fall through to `_` instead of throwing.
 * @module match-msg
 */

import { matchAll } from "slang-ts";
import type { MatchHandlers, MatchReturn } from "./types";

type MatchTag = string | number | boolean | symbol;

function isMatchTag(tag: unknown): tag is MatchTag {
  const kind = typeof tag;
  return kind === "string" || kind === "number" || kind === "boolean" || kind === "symbol";
}

export function match<M, P extends MatchHandlers<M>>(msg: M, handlers: P): MatchReturn<M, P> {
  const fallback = handlers._;
  if (typeof fallback !== "function") {
    throw new Error("Non-exhaustive match — match requires a '_' fallback handler");
  }
  const tag = (msg as { msg?: unknown } | null | undefined)?.msg;
  if (!isMatchTag(tag)) return fallback(msg) as MatchReturn<M, P>;
  const adapted: Record<string, () => unknown> = {};
  for (const [key, handler] of Object.entries(handlers)) {
    adapted[key] = () => handler(msg);
  }
  const out = matchAll(tag, { ...adapted, _: () => fallback(msg) });
  return out as MatchReturn<M, P>;
}
