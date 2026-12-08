/**
 * Unified sandbox isolate factory (`createIsolate`).
 *
 * One entry point for untrusted or non-JavaScript code:
 * - `type: "wasm"` (default): locked-down WebAssembly sandbox (JS, Python, or `.wasm` binary)
 * - `type: "vm"`: dedicated OS subprocess with strict OS memory isolation
 *
 * Both share the exact same `receive`, `on`, `stats`, `stop` handle and `{ pool }` option.
 * @module isolate
 */

import { createVm } from "./vm";
import { createWasm } from "./wasm";
import type { Isolate, IsolateOptions, Vm, VmOptions, VmSource, Wasm, WasmOptions, WasmSource } from "./types";

/** Create a dedicated OS subprocess isolate (`type: "vm"`). */
export function createIsolate(
  source: VmSource,
  options: { readonly type: "vm" } & VmOptions,
): Vm;
/** Create a locked-down WebAssembly isolate (`type: "wasm"`, default). */
export function createIsolate(
  source: WasmSource,
  options?: { readonly type?: "wasm" } & WasmOptions,
): Wasm;
/**
 * Create an isolated execution environment (`wasm` by default, or `vm` for an OS subprocess).
 *
 * @example
 * const py = createIsolate({ file: "./actors/score.py" }, { type: "wasm", pool: 2 });
 * const vm = createIsolate((self, msg) => self.send("done", msg.data), { type: "vm" });
 */
export function createIsolate(source: WasmSource, options?: IsolateOptions): Isolate {
  if (options?.type === "vm") {
    const { type: _type, ...vmOptions } = options;
    if (source instanceof Uint8Array) {
      throw new Error('createIsolate({ type: "vm" }) expects a callback, stringified handler, or { file }');
    }
    return createVm(source as VmSource, vmOptions);
  }

  const wasmOptions: WasmOptions | undefined = options
    ? (() => {
        const { type: _type, ...rest } = options;
        return rest;
      })()
    : undefined;
  return createWasm(source, wasmOptions);
}
