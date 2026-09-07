/**
 * @nilejs/future — High-performance actor and promise primitives for Bun and Node.js.
 *
 * Exports the future actor system (createSupervisor) and re-exports
 * slang functional utilities (Result, Option, match, safeTry, etc.).
 */

// Future actor system
export * from "./src/future";

// Slang functional utilities
export * from "./src";

// Our `match` (message-tag dispatch on `.msg`) wins over slang-ts `match`
// (Result/Option dispatch on `.type`) — explicit export beats star-conflict.
// slang's match stays importable directly from "slang-ts".
export { match } from "./src/future/match-msg";
