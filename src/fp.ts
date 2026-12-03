/**
 * Functional programming utilities subpath (`@nilejs/future/fp`).
 *
 * Re-exports `slang-ts` (`Ok`, `Err`, `option`, `safeTry`, `matchAll`, `pipe`,
 * `list`, `struct`, `sets`, `superPromise`, `println`, etc.) along with
 * Future's unified `match()` that handles `Result`, `Option`, and `Message`.
 */

export * from "slang-ts";
export { match } from "./future/match-msg";
export type { MatchFn, MatchHandlers, MatchReturn } from "./future/types";
