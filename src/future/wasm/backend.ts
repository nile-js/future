/**
 * Internal WASM execution backend.
 *
 * Hides `@wasmer/sdk/node` behind a narrow factory contract so user code never
 * couples to Wasmer and tests can inject a deterministic offline backend.
 * Shares one refcounted `Wasmer` client per cache key and closes it when the
 * last active isolate shuts down so Bun processes exit cleanly.
 */

import { safeTry } from "slang-ts";
import type { WasmFileSystem, WasmRuntime } from "../types";

/** Pinned default runtime packages (internal — exact pins stay cached offline). */
export const DEFAULT_WASM_PACKAGES: Readonly<Record<"js" | "python", string>> = {
  js: "wasmer/edgejs@=0.2.5",
  python: "python/python@=3.13.20",
};

/** Running guest process handle exposed to `createWasm`. */
export type WasmProcessHandle = {
  readonly writeStdin: (data: string) => Promise<void>;
  readonly closeStdin: () => Promise<void>;
  readonly stdoutLines: () => AsyncIterable<string>;
  readonly stderrLines: () => AsyncIterable<string>;
  readonly wait: () => Promise<{ readonly exitCode: number; readonly reason: string }>;
  readonly kill: () => Promise<void>;
};

/** Running sandbox handle exposed to `createWasm`. */
export type WasmSandboxHandle = {
  readonly fs: WasmFileSystem;
  readonly spawn: (params: {
    readonly command: string;
    readonly args: readonly string[];
  }) => Promise<WasmProcessHandle>;
  readonly close: () => Promise<void>;
};

/** Parameters passed from `createWasm` to the backend to launch a sandbox. */
export type WasmLaunchSpec = {
  readonly runtime: WasmRuntime;
  readonly binaryBytes?: Uint8Array;
  readonly files: Readonly<Record<string, string | Uint8Array>>;
  readonly env: Readonly<Record<string, string>>;
  readonly network: boolean;
  readonly extraPackages?: readonly string[];
  readonly cache?: false | "memory" | string;
};

/** Pluggable WASM engine contract (Wasmer by default, mockable in unit tests). */
export type WasmBackend = {
  readonly createSandbox: (spec: WasmLaunchSpec) => Promise<WasmSandboxHandle>;
};

// Minimal structural types for lazy-loaded @wasmer/sdk/node so TypeScript builds
// cleanly without pulling @wasmer/sdk into dist bundles.
type WasmerPackageLike = {
  readonly id: string;
  readonly commands: readonly string[];
  readonly entrypoint?: string;
};
type WasmerProcessLike = {
  readonly stdin: { write: (data: string | Uint8Array) => Promise<void>; close: () => Promise<void> } | null;
  readonly stdout: { lines: () => AsyncIterable<string> } | null;
  readonly stderr: { lines: () => AsyncIterable<string> } | null;
  readonly wait: (options?: { check?: boolean }) => Promise<{ exitCode: number; reason: string }>;
  readonly kill: () => Promise<void>;
};
type WasmerSandboxLike = {
  readonly fs: WasmFileSystem;
  readonly command: (
    selector: string | WasmerPackageLike,
    args?: readonly string[],
  ) => { spawn: (opts: { stdin: "pipe"; stdout: "pipe"; stderr: "pipe" }) => Promise<WasmerProcessLike> };
  readonly close: () => Promise<void>;
};
type WasmerClientLike = {
  readonly ready: () => Promise<unknown>;
  readonly packages: { load: (source: string | Uint8Array) => Promise<WasmerPackageLike> };
  readonly sandboxes: {
    create: (options: {
      packages?: readonly (string | WasmerPackageLike)[];
      files?: Readonly<Record<string, string | Uint8Array>>;
      env?: Readonly<Record<string, string>>;
      network?: { mode: "disabled" } | { mode: "host" };
    }) => Promise<WasmerSandboxLike>;
  };
  readonly close: () => Promise<void>;
};
type WasmerConstructorLike = new (options?: {
  cache?: false | "memory" | { directory?: string };
}) => WasmerClientLike;

type PooledClient = {
  readonly client: WasmerClientLike;
  refs: number;
};

const pooledClients = new Map<string, PooledClient>();
let cachedConstructor: WasmerConstructorLike | null = null;

async function loadWasmerConstructor(): Promise<WasmerConstructorLike> {
  if (cachedConstructor) return cachedConstructor;
  const loaded = await safeTry(async () => {
    const mod = (await import("@wasmer/sdk/node")) as { Wasmer?: WasmerConstructorLike };
    if (typeof mod.Wasmer !== "function") {
      throw new Error("Loaded @wasmer/sdk/node module does not export Wasmer");
    }
    return mod.Wasmer;
  });
  if (loaded.isErr) {
    throw new Error(
      `The @wasmer/sdk package is required for createWasm. Install it with \`bun add @wasmer/sdk\`. (${loaded.error})`,
    );
  }
  cachedConstructor = loaded.value;
  return loaded.value;
}

function cacheKeyOf(cache: WasmLaunchSpec["cache"]): string {
  if (cache === false) return "false";
  if (cache === "memory") return "memory";
  if (typeof cache === "string") return `dir:${cache}`;
  return "default";
}

function toWasmerCacheOption(
  cache: WasmLaunchSpec["cache"],
): false | "memory" | { directory: string } | undefined {
  if (cache === false || cache === "memory") return cache;
  if (typeof cache === "string") return { directory: cache };
  return undefined;
}

async function acquireClient(cache: WasmLaunchSpec["cache"]): Promise<{
  readonly client: WasmerClientLike;
  readonly release: () => Promise<void>;
}> {
  const key = cacheKeyOf(cache);
  let entry = pooledClients.get(key);
  if (!entry) {
    const WasmerCtor = await loadWasmerConstructor();
    const cacheOpt = toWasmerCacheOption(cache);
    const client = new WasmerCtor(cacheOpt === undefined ? undefined : { cache: cacheOpt });
    entry = { client, refs: 0 };
    pooledClients.set(key, entry);
  }
  entry.refs++;
  await entry.client.ready();

  let released = false;
  const release = async (): Promise<void> => {
    if (released) return;
    released = true;
    const current = pooledClients.get(key);
    if (!current) return;
    current.refs = Math.max(0, current.refs - 1);
    if (current.refs === 0) {
      pooledClients.delete(key);
      await safeTry(() => current.client.close());
    }
  };

  return { client: entry.client, release };
}

/** Wrap a raw Wasmer process into Future's narrow `WasmProcessHandle`. */
function wrapProcess(proc: WasmerProcessLike): WasmProcessHandle {
  const emptyAsync = async function* (): AsyncGenerator<string> {};
  return {
    writeStdin: async (data: string) => {
      if (!proc.stdin) throw new Error("WASM guest stdin is not piped");
      await proc.stdin.write(data);
    },
    closeStdin: async () => {
      await proc.stdin?.close();
    },
    stdoutLines: () => (proc.stdout ? proc.stdout.lines() : emptyAsync()),
    stderrLines: () => (proc.stderr ? proc.stderr.lines() : emptyAsync()),
    wait: async () => {
      const res = await proc.wait({ check: false });
      return { exitCode: res.exitCode, reason: res.reason };
    },
    kill: () => proc.kill(),
  };
}

/**
 * Create the default Wasmer-backed `WasmBackend`.
 * Loads `@wasmer/sdk/node` lazily on first sandbox creation.
 */
export function createWasmerBackend(): WasmBackend {
  return {
    createSandbox: async (spec: WasmLaunchSpec): Promise<WasmSandboxHandle> => {
      const { client, release } = await acquireClient(spec.cache);
      const packages: (string | WasmerPackageLike)[] = [];
      let binaryPkg: WasmerPackageLike | undefined;

      const setup = await safeTry(async () => {
        if (spec.runtime === "js") {
          packages.push(DEFAULT_WASM_PACKAGES.js);
        } else if (spec.runtime === "python") {
          packages.push(DEFAULT_WASM_PACKAGES.python);
        } else if (spec.binaryBytes) {
          binaryPkg = await client.packages.load(spec.binaryBytes);
          packages.push(binaryPkg);
        }
        if (spec.extraPackages) {
          packages.push(...spec.extraPackages);
        }

        const sandbox = await client.sandboxes.create({
          packages,
          files: spec.files,
          env: spec.env,
          network: spec.network ? { mode: "host" } : { mode: "disabled" },
        });
        return sandbox;
      });

      if (setup.isErr) {
        await release();
        throw new Error(setup.error);
      }

      const sandbox = setup.value;
      let closed = false;

      return {
        fs: sandbox.fs,
        spawn: async ({ command, args }) => {
          const selector: string | WasmerPackageLike =
            spec.runtime === "binary" && command === "main" && binaryPkg ? binaryPkg : command;
          const proc = await sandbox.command(selector, args).spawn({
            stdin: "pipe",
            stdout: "pipe",
            stderr: "pipe",
          });
          return wrapProcess(proc);
        },
        close: async () => {
          if (closed) return;
          closed = true;
          await safeTry(() => sandbox.close());
          await release();
        },
      };
    },
  };
}
