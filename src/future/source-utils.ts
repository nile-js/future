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

/**
 * Enrich `ReferenceError: X is not defined` inside isolated inline actors/VMs
 * with an actionable hint so developers immediately see how to pass data/services.
 */
export function formatIsolatedRuntimeError(error: string): string {
  if (/(?:ReferenceError:\s+)?(?:Can't find variable:\s+\S+|.+\s+is not defined)/.test(error)) {
    return `${error} (inline actors run in an isolated context and cannot capture outer variables; pass data in receive(), load a { file }, or expose host services via supervisor resources)`;
  }
  return error;
}

/**
 * Filter out Node.js eval/input-type flags so child worker threads and forked
 * VM subprocesses boot their own entry module cleanly when host runs via `-e`.
 */
export function sanitizeNodeExecArgv(execArgv: readonly string[]): string[] {
  const skipValueFlags = new Set(["--input-type", "-e", "--eval", "-p", "--print"]);
  const out: string[] = [];
  for (let i = 0; i < execArgv.length; i++) {
    const arg = execArgv[i]!;
    if (arg.startsWith("--input-type=") || arg.startsWith("--eval=") || arg.startsWith("--print=")) {
      continue;
    }
    if (skipValueFlags.has(arg)) {
      i++;
      continue;
    }
    out.push(arg);
  }
  return out;
}
