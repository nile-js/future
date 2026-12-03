/**
 * Zero-dependency source helpers shared by workers, VMs, supervisors, and WASM.
 *
 * Kept free of Node/runtime imports so `worker-bootstrap.ts` and `vm-bootstrap.ts`
 * avoid pulling heavy modules on every thread/process boot.
 * @module source-utils
 */

import type { FileSource } from "./types";

/** Type guard for `{ file: string }` handler inputs. */
export function isFileSource(value: unknown): value is FileSource {
  return (
    typeof value === "object"
    && value !== null
    && "file" in value
    && typeof (value as FileSource).file === "string"
  );
}

/**
 * Patterns rejected in serialized inline actor/VM callbacks.
 * Blocks direct and indirect host escapes (`require`, `(require)(...)`, `Bun`,
 * `process`, `globalThis`, `import()`, `eval`, `(0, eval)`, `Function`, `.constructor`).
 */
const DANGEROUS_CALLBACK_PATTERNS: readonly RegExp[] = [
  /\brequire\b/,
  /\bprocess\b/,
  /\bglobalThis\b/,
  /\bBun\b/,
  /\bimport\s*\(/,
  /\beval\b/,
  /\bFunction\b/,
  /\.\s*constructor\b/,
  /\[\s*["'`]constructor["'`]\s*\]/,
];

/** Returns true when a serialized callback contains a blocked host-escape pattern. */
export function hasDangerousCallbackPattern(callbackSource: string): boolean {
  return DANGEROUS_CALLBACK_PATTERNS.some((pattern) => pattern.test(callbackSource));
}
