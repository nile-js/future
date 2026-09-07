# Intent: match() message-dispatch helper

## What
New internal `match(msg, handlers)` helper wrapping slang-ts `matchAll` (0.0.8, primitives-only —
verified in dist source + official docs). Dispatches on `msg.msg`, passes full message to handlers,
requires `_` fallback. Exposed three ways: `import { match }` (shadows slang's `.type`-based
`match` at our root barrel — explicit export wins), `ctx.match` (no import), bare `match` global
inside serialized worker/vm callbacks (injected by bootstraps; `globalThis` literal is banned by
callback validator, bare identifiers pass).

## Why
User vetoed if/else dispatch; slang `matchAll` throws on message objects (latest 0.0.8 confirmed).
`match(msg, { tag: (m) => ... })` restores spec-intended tag-dispatch semantics with zero if/else.

## How
1. `src/future/match-msg.ts` (new): `match()` + primitive-tag delegation to slang `matchAll`.
2. Types: `MatchHandlers`, `MatchFn` in `types.ts`; `match` field on `ActorContext` + `VmContext`.
3. `worker-bootstrap.ts` + `vm-bootstrap.ts`: `Object.assign(globalThis, { match })`, add to ctx factories.
4. Barrels: `src/future/index.ts` named export; root `index.ts` explicit export (beats star-conflict).
5. Docs revert if/else → `match()`; docs-verify tests use `match()` in worker callbacks (proves injection).

## Impact
- New public API `match` (easy to remove: one file + 4 injection lines + barrel lines).
- Root `match` now ours, not slang's (slang's still importable from `slang-ts` directly; nothing in src uses it).
- No behavior change to existing paths; full suite must stay 410 green.
