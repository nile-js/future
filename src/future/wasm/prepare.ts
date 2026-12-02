/**
 * Source preparation and runtime inference for `createWasm`.
 *
 * Keeps `wasm/index.ts` focused on isolate lifecycle and message routing while
 * isolating file reading, runtime inference, and guest bootstrap wiring here.
 */

import { existsSync, readFileSync } from "node:fs";
import { extname, resolve } from "node:path";
import { buildJsGuestBootstrap } from "./js-guest";
import { buildPythonGuestBootstrap } from "./python-guest";
import type { FileSource, WasmOptions, WasmRuntime, WasmSource } from "../types";

/** Type guard for `{ file: string }` handler inputs. */
export function isFileSource(value: unknown): value is FileSource {
  return (
    typeof value === "object"
    && value !== null
    && "file" in value
    && typeof (value as FileSource).file === "string"
  );
}

/** Normalized sandbox launch inputs resolved from any `WasmSource`. */
export type PreparedWasmLaunch = {
  readonly runtime: WasmRuntime;
  readonly command: string;
  readonly args: readonly string[];
  readonly files: Record<string, string | Uint8Array>;
  readonly binaryBytes?: Uint8Array;
};

function inferRuntimeFromExtension(filePath: string): WasmRuntime {
  const ext = extname(filePath).toLowerCase();
  if (ext === ".py") return "python";
  if (ext === ".wasm" || ext === ".webc") return "binary";
  return "js";
}

function prepareScriptedLaunch(params: {
  readonly runtime: "js" | "python";
  readonly code: string;
  readonly files: Record<string, string | Uint8Array>;
  readonly options: WasmOptions;
}): PreparedWasmLaunch {
  const { runtime, code, files, options } = params;
  if (runtime === "python") {
    files["_future_user.py"] = code;
    files["_future_guest.py"] = buildPythonGuestBootstrap({ entry: options.entry });
    return {
      runtime: "python",
      command: options.command ?? "python",
      args: options.args ?? ["-u", "/workspace/_future_guest.py"],
      files,
    };
  }

  files["_future_user.mjs"] = code;
  files["_future_guest.mjs"] = buildJsGuestBootstrap({ mode: "module", entry: options.entry });
  return {
    runtime: "js",
    command: options.command ?? "node",
    args: options.args ?? ["/workspace/_future_guest.mjs"],
    files,
  };
}

/** Resolve user input (callback, inline string, bytes, or `{ file }`) into launch parameters. */
export function prepareWasmLaunch(source: WasmSource, options: WasmOptions): PreparedWasmLaunch {
  const files: Record<string, string | Uint8Array> = { ...(options.files ?? {}) };

  if (typeof source === "function") {
    if (options.runtime && options.runtime !== "js") {
      throw new Error(`Function callbacks require runtime "js", received "${options.runtime}"`);
    }
    files["_future_guest.mjs"] = buildJsGuestBootstrap({
      mode: "callback",
      callbackSource: source.toString(),
    });
    return {
      runtime: "js",
      command: options.command ?? "node",
      args: options.args ?? ["/workspace/_future_guest.mjs"],
      files,
    };
  }

  if (source instanceof Uint8Array) {
    if (options.runtime && options.runtime !== "binary") {
      throw new Error(`Binary Uint8Array input requires runtime "binary", received "${options.runtime}"`);
    }
    return {
      runtime: "binary",
      command: options.command ?? "main",
      args: options.args ?? [],
      files,
      binaryBytes: source,
    };
  }

  if (isFileSource(source)) {
    const absPath = resolve(source.file);
    if (!existsSync(absPath)) {
      throw new Error(`WASM source file not found: ${absPath}`);
    }
    const runtime = options.runtime ?? inferRuntimeFromExtension(absPath);
    if (runtime === "binary") {
      return {
        runtime: "binary",
        command: options.command ?? "main",
        args: options.args ?? [],
        files,
        binaryBytes: new Uint8Array(readFileSync(absPath)),
      };
    }
    const code = readFileSync(absPath, "utf8");
    return prepareScriptedLaunch({ runtime, code, files, options });
  }

  if (typeof source === "string") {
    const runtime = options.runtime ?? "js";
    if (runtime === "binary") {
      throw new Error('Runtime "binary" expects Uint8Array bytes or `{ file: "./mod.wasm" }`, not inline code');
    }
    return prepareScriptedLaunch({ runtime, code: source, files, options });
  }

  throw new Error("Unsupported source for createWasm: pass a callback, code string, Uint8Array, or { file }");
}
