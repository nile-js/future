/**
 * createWasm — sandboxed WebAssembly isolate with `createVm`-aligned ergonomics.
 *
 * Runs untrusted JS (default), Python, or compiled WASI/WASIX binaries inside
 * an isolated WASM sandbox with deny-by-default permissions (`network: false`,
 * `fs: false`, `env: {}`). Relays messages through Future's JSON envelope layer
 * (`send` / `receive` / `close`).
 */

import { safeTry } from "slang-ts";
import { actorErr, actorOk } from "../errors";
import { createPoolRunner, resolvePoolConfig } from "../pool-runner";
import type { PoolSlotHandle } from "../pool-runner";
import { executeWithSendPolicy } from "../send-policy";
import { createWasmerBackend } from "./backend";
import type { WasmBackend, WasmProcessHandle, WasmSandboxHandle } from "./backend";
import { normalizeGuestPath, resolveFsMounts, seedSandboxMounts, syncMountsBackToHost } from "./fs-sync";
import type { ResolvedFsMount } from "./fs-sync";
import { isFileSource, prepareWasmLaunch } from "./prepare";
import { DEFAULT_WASM_MAX_FRAME_BYTES, decodeGuestLine, encodeHostFrame } from "./protocol";
import type {
  FutureResult,
  IsolateErrorEvent,
  IsolateExitEvent,
  IsolateStartEvent,
  MainToWasmMessage,
  PoolStats,
  SendPolicy,
  Wasm,
  WasmEventMap,
  WasmEventName,
  WasmFileSystem,
  WasmMessage,
  WasmOptions,
  WasmSource,
} from "../types";

const DEFAULT_STARTUP_TIMEOUT_MS = 30_000;
const MAX_STDERR_CHARS = 8_192;

let idCounter = 0;
function generateId(prefix: string): string {
  return `${prefix}-${Date.now()}-${++idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}

/** Lazy filesystem facade exposed on `wasm.fs` only when `permissions.fs` is opted in. */
function createDeferredFs(getSandbox: () => Promise<WasmSandboxHandle>): WasmFileSystem {
  return Object.freeze({
    readFile: async (path) => (await getSandbox()).fs.readFile(normalizeGuestPath(path)),
    readText: async (path) => (await getSandbox()).fs.readText(normalizeGuestPath(path)),
    writeFile: async (path, data) => (await getSandbox()).fs.writeFile(normalizeGuestPath(path), data),
    writeText: async (path, text) => (await getSandbox()).fs.writeText(normalizeGuestPath(path), text),
    mkdir: async (path, opts) => (await getSandbox()).fs.mkdir(normalizeGuestPath(path), opts),
    readDir: async (path) => (await getSandbox()).fs.readDir(normalizeGuestPath(path)),
    stat: async (path) => (await getSandbox()).fs.stat(normalizeGuestPath(path)),
    remove: async (path, opts) => (await getSandbox()).fs.remove(normalizeGuestPath(path), opts),
    rename: async (from, to) => (await getSandbox()).fs.rename(normalizeGuestPath(from), normalizeGuestPath(to)),
  });
}

/**
 * Create a sandboxed WebAssembly isolate using a pluggable backend.
 * Exported internally for deterministic offline testing.
 */
export function createWasmWithBackend(params: {
  readonly source: WasmSource;
  readonly options?: WasmOptions;
  readonly backend: WasmBackend;
}): Wasm {
  const options = params.options ?? {};
  if (options.pool) {
    const poolConfig = resolvePoolConfig(options.pool);
    const poolId = generateId("wasm-pool");
    const { pool: _pool, ...slotOptions } = options;
    const launchMeta = prepareWasmLaunch(params.source, slotOptions);

    const runner = createPoolRunner<WasmMessage, IsolateStartEvent, IsolateExitEvent, IsolateErrorEvent>({
      config: poolConfig,
      closedCategory: "ISOLATE_CLOSED",
      closedMessage: `WASM pool ${poolId} is stopped`,
      spawnSlot: (): PoolSlotHandle<WasmMessage, IsolateStartEvent, IsolateExitEvent, IsolateErrorEvent> => {
        const slot = createWasmWithBackend({ source: params.source, options: slotOptions, backend: params.backend });
        return {
          runJob: (msg, data, timeoutMs) =>
            slot.receive(msg, data, { timeout: timeoutMs ?? slotOptions.timeoutMs ?? 30_000 }),
          onMsg: (fn) => slot.on("msg", fn),
          onStart: (fn) => slot.on("start", fn),
          onExit: (fn) => slot.on("exit", fn),
          onError: (fn) => slot.on("error", fn),
          stop: () => slot.stop(),
        };
      },
      makeExitEvent: (reason) => ({ id: poolId, reason, exitedAt: Date.now() }),
    });

    return Object.freeze({
      id: poolId,
      runtime: launchMeta.runtime,
      receive: runner.receive,
      on: <K extends WasmEventName>(event: K, fn: (payload: WasmEventMap[K]) => void) =>
        runner.on(event, fn as (payload: unknown) => void),
      stats: runner.stats,
      stop: runner.stop,
    });
  }

  const launch = prepareWasmLaunch(params.source, options);
  const wasmId = generateId("wasm");

  const permissions = options.permissions ?? {};
  const networkEnabled = permissions.network === true;
  const env = permissions.env ? { ...permissions.env } : {};
  const fsOption = permissions.fs ?? false;
  const fsEnabled = fsOption !== false;
  const fsMounts: readonly ResolvedFsMount[] =
    typeof fsOption === "object" && fsOption !== null ? resolveFsMounts(fsOption) : [];

  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_WASM_MAX_FRAME_BYTES;
  const startupTimeoutMs = options.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS;
  const messageTimeoutMs = options.timeoutMs;

  let closed = false;
  let ready = false;
  let startedAt = 0;
  let completed = 0;
  let closingPromise: Promise<void> | null = null;
  let sandboxHandle: WasmSandboxHandle | null = null;
  let sandboxCreation: Promise<WasmSandboxHandle | null> | null = null;
  let processHandle: WasmProcessHandle | null = null;
  let messageTimer: ReturnType<typeof setTimeout> | null = null;
  let startupTimer: ReturnType<typeof setTimeout> | null = null;
  let stderrBuffer = "";

  const subscribers = new Set<(msg: WasmMessage) => void>();
  const startListeners = new Set<(ev: IsolateStartEvent) => void>();
  const exitListeners = new Set<(ev: IsolateExitEvent) => void>();
  const errorListeners = new Set<(ev: IsolateErrorEvent) => void>();
  const pendingOutbound: WasmMessage[] = [];
  const pendingAcks = new Set<(res: FutureResult<void>) => void>();

  function emitError(error: string): void {
    const event: IsolateErrorEvent = { id: wasmId, error, timestamp: Date.now() };
    for (const fn of [...errorListeners]) fn(event);
  }

  function emitExit(reason: string): void {
    const event: IsolateExitEvent = { id: wasmId, reason, exitedAt: Date.now() };
    for (const fn of [...exitListeners]) fn(event);
    subscribers.clear();
    startListeners.clear();
    exitListeners.clear();
    errorListeners.clear();
  }

  function resolvePendingAcks(res: FutureResult<void>): void {
    for (const resolve of [...pendingAcks]) {
      pendingAcks.delete(resolve);
      resolve(res);
    }
  }

  let resolveSandboxReady!: (handle: WasmSandboxHandle) => void;
  let rejectSandboxReady!: (error: Error) => void;
  const sandboxReadyPromise = new Promise<WasmSandboxHandle>((res, rej) => {
    resolveSandboxReady = res;
    rejectSandboxReady = rej;
  });
  // Avoid unhandled rejection if caller closes before accessing wasm.fs
  sandboxReadyPromise.catch(() => {});

  function clearTimers(): void {
    if (startupTimer) { clearTimeout(startupTimer); startupTimer = null; }
    if (messageTimer) { clearTimeout(messageTimer); messageTimer = null; }
  }

  function armMessageTimer(): void {
    if (messageTimeoutMs === undefined || closed) return;
    if (messageTimer) clearTimeout(messageTimer);
    messageTimer = setTimeout(() => {
      if (!closed) {
        console.error(`[wasm ${wasmId}] message timed out after ${messageTimeoutMs}ms; stopping isolate`);
        void stop();
      }
    }, messageTimeoutMs);
  }

  function clearMessageTimer(): void {
    if (messageTimer) { clearTimeout(messageTimer); messageTimer = null; }
  }

  function writeToGuest(frame: MainToWasmMessage): void {
    if (!processHandle || closed) return;
    const encoded = encodeHostFrame({ message: frame, maxFrameBytes });
    if (encoded.isErr) {
      console.error(`[wasm ${wasmId}] error: ${encoded.error}`);
      return;
    }
    void processHandle.writeStdin(encoded.value).catch((err) => {
      if (!closed) {
        const msg = err instanceof Error ? err.message : String(err);
        console.error(`[wasm ${wasmId}] stdin write failed: ${msg}`);
        void stop();
      }
    });
  }

  function flushPending(): void {
    while (pendingOutbound.length > 0 && !closed) {
      const next = pendingOutbound.shift()!;
      armMessageTimer();
      writeToGuest({ v: 1, type: "MSG", msg: next });
    }
  }

  async function pumpStderr(proc: WasmProcessHandle): Promise<void> {
    await safeTry(async () => {
      for await (const line of proc.stderrLines()) {
        if (stderrBuffer.length < MAX_STDERR_CHARS) {
          stderrBuffer += (stderrBuffer ? "\n" : "") + line;
          if (stderrBuffer.length > MAX_STDERR_CHARS) {
            stderrBuffer = stderrBuffer.slice(0, MAX_STDERR_CHARS);
          }
        }
      }
    });
  }

  async function pumpStdout(proc: WasmProcessHandle): Promise<void> {
    await safeTry(async () => {
      for await (const line of proc.stdoutLines()) {
        if (closed) break;
        const decoded = decodeGuestLine({ line, maxFrameBytes });
        if (decoded.kind === "ignore") continue;
        if (decoded.kind === "invalid") {
          console.error(`[wasm ${wasmId}] error: ${decoded.error}`);
          await stop();
          return;
        }
        const frame = decoded.frame;
        if (frame.type === "READY") {
          if (startupTimer) { clearTimeout(startupTimer); startupTimer = null; }
          ready = true;
          startedAt = Date.now();
          writeToGuest({ v: 1, type: "INIT", id: wasmId });
          const startEvent: IsolateStartEvent = { id: wasmId, startedAt };
          for (const fn of [...startListeners]) fn(startEvent);
          flushPending();
          continue;
        }
        if (frame.type === "SEND") {
          clearMessageTimer();
          completed++;
          resolvePendingAcks(actorOk());
          const message: WasmMessage = { msg: frame.msg, data: frame.data, from: wasmId };
          for (const fn of [...subscribers]) fn(message);
          continue;
        }
        if (frame.type === "ERROR") {
          console.error(`[wasm ${wasmId}] error: ${frame.error}`);
          emitError(frame.error);
          await stopWithReason(`error: ${frame.error}`);
          return;
        }
        if (frame.type === "CLOSED") {
          await stopWithReason("closed");
          return;
        }
      }
    });
  }

  async function boot(): Promise<void> {
    startupTimer = setTimeout(() => {
      if (!ready && !closed) {
        console.error(`[wasm ${wasmId}] startup timed out after ${startupTimeoutMs}ms; stopping isolate`);
        void stop();
      }
    }, startupTimeoutMs);

    const createPromise = safeTry(() =>
      params.backend.createSandbox({
        runtime: launch.runtime,
        binaryBytes: launch.binaryBytes,
        files: launch.files,
        env,
        network: networkEnabled,
        extraPackages: options.packages,
        cache: options.cache,
      }),
    );
    sandboxCreation = createPromise.then((res) => (res.isOk ? res.value : null));
    const created = await createPromise;
    sandboxCreation = null;

    if (created.isErr) {
      clearTimers();
      rejectSandboxReady(new Error(created.error));
      if (!closed) {
        console.error(`[wasm ${wasmId}] failed to start sandbox: ${created.error}`);
        closed = true;
        subscribers.clear();
        pendingOutbound.length = 0;
      }
      return;
    }

    const sandbox = created.value;
    if (closed) {
      rejectSandboxReady(new Error("WASM isolate closed before startup finished"));
      await sandbox.close();
      return;
    }

    if (fsMounts.length > 0) {
      const seeded = await safeTry(() => seedSandboxMounts({ fs: sandbox.fs, mounts: fsMounts }));
      if (seeded.isErr) {
        clearTimers();
        rejectSandboxReady(new Error(seeded.error));
        console.error(`[wasm ${wasmId}] failed to seed filesystem mounts: ${seeded.error}`);
        await sandbox.close();
        closed = true;
        subscribers.clear();
        pendingOutbound.length = 0;
        return;
      }
    }

    sandboxHandle = sandbox;
    resolveSandboxReady(sandbox);

    const spawned = await safeTry(() =>
      sandbox.spawn({ command: launch.command, args: launch.args }),
    );
    if (spawned.isErr) {
      clearTimers();
      if (!closed) {
        console.error(`[wasm ${wasmId}] failed to launch guest command: ${spawned.error}`);
        await stop();
      }
      return;
    }

    const proc = spawned.value;
    if (closed) {
      await safeTry(() => proc.kill());
      return;
    }
    processHandle = proc;

    const stderrPump = pumpStderr(proc);
    const stdoutPump = pumpStdout(proc);

    const exitResult = await safeTry(() => proc.wait());
    await Promise.all([stdoutPump, stderrPump]);

    if (!closed) {
      const detail = exitResult.isOk
        ? `code=${exitResult.value.exitCode}, reason=${exitResult.value.reason}`
        : `wait failed: ${exitResult.error}`;
      const stderrNote = stderrBuffer ? ` | stderr: ${stderrBuffer}` : "";
      console.error(`[wasm ${wasmId}] guest exited unexpectedly (${detail}${stderrNote}); isolate stopped`);
      await stop();
    }
  }

  function deliverSync(msg: string, data?: unknown): FutureResult<void> {
    if (closed) {
      return actorErr("ISOLATE_CLOSED", `WASM isolate ${wasmId} is stopped`);
    }
    const envelope: WasmMessage = { msg, ...(data !== undefined ? { data } : {}), from: "host" };
    if (!ready) {
      pendingOutbound.push(envelope);
      return actorOk();
    }
    armMessageTimer();
    writeToGuest({ v: 1, type: "MSG", msg: envelope });
    return actorOk();
  }

  function deliverWithAck(msg: string, data: unknown, signal?: AbortSignal): Promise<FutureResult<void>> {
    const delivered = deliverSync(msg, data);
    if (delivered.isErr) {
      return Promise.resolve(delivered);
    }
    return new Promise<FutureResult<void>>((resolve) => {
      const onDone = (res: FutureResult<void>) => {
        signal?.removeEventListener("abort", onAbort);
        resolve(res);
      };
      const onAbort = () => {
        pendingAcks.delete(onDone);
        resolve(actorErr("SEND_TIMEOUT", `WASM isolate ${wasmId} did not respond in time`));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      pendingAcks.add(onDone);
    });
  }

  function receive(msg: string, data?: unknown): FutureResult<void>;
  function receive(msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  function receive(msg: string, data?: unknown, options?: SendPolicy): FutureResult<void> | Promise<FutureResult<void>> {
    if (options === undefined) {
      return deliverSync(msg, data);
    }
    return executeWithSendPolicy({
      policy: options,
      attempt: (signal) => (options.timeout !== undefined ? deliverWithAck(msg, data, signal) : deliverSync(msg, data)),
      onTimeout: () => { void stopWithReason("message_timeout"); },
      timeoutMessage: `WASM isolate ${wasmId} did not respond within ${options.timeout} ms`,
    });
  }

  function on<K extends WasmEventName>(event: K, fn: (payload: WasmEventMap[K]) => void): () => void {
    if (closed) return () => {};
    if (event === "msg") {
      const handler = fn as (payload: WasmMessage) => void;
      subscribers.add(handler);
      return () => subscribers.delete(handler);
    }
    if (event === "start") {
      const handler = fn as (payload: IsolateStartEvent) => void;
      startListeners.add(handler);
      if (ready) {
        const snapshot: IsolateStartEvent = { id: wasmId, startedAt };
        queueMicrotask(() => {
          if (!closed && startListeners.has(handler)) handler(snapshot);
        });
      }
      return () => startListeners.delete(handler);
    }
    if (event === "exit") {
      const handler = fn as (payload: IsolateExitEvent) => void;
      exitListeners.add(handler);
      return () => exitListeners.delete(handler);
    }
    if (event === "error") {
      const handler = fn as (payload: IsolateErrorEvent) => void;
      errorListeners.add(handler);
      return () => errorListeners.delete(handler);
    }
    return () => {};
  }

  function stats(): PoolStats {
    const isBusy = pendingAcks.size > 0 ? 1 : 0;
    return { size: 1, busy: isBusy, idle: 1 - isBusy, queued: 0, completed, replaced: 0 };
  }

  async function stopWithReason(reason: string): Promise<void> {
    if (closingPromise) return closingPromise;
    closed = true;
    clearTimers();
    pendingOutbound.length = 0;
    resolvePendingAcks(actorErr("ISOLATE_CLOSED", `WASM isolate ${wasmId} is stopped`));
    emitExit(reason);

    closingPromise = (async () => {
      const proc = processHandle;
      processHandle = null;
      if (proc) {
        const encoded = encodeHostFrame({ message: { v: 1, type: "CLOSE" }, maxFrameBytes });
        if (encoded.isOk) {
          await safeTry(() => proc.writeStdin(encoded.value));
        }
        await safeTry(() => proc.closeStdin());
        await safeTry(() => proc.kill());
      }

      let sandbox = sandboxHandle;
      sandboxHandle = null;
      if (!sandbox && sandboxCreation) {
        sandbox = await sandboxCreation;
      }
      if (sandbox) {
        if (fsMounts.some((m) => m.syncOnClose)) {
          const synced = await safeTry(() => syncMountsBackToHost({ fs: sandbox.fs, mounts: fsMounts }));
          if (synced.isErr) {
            console.error(`[wasm ${wasmId}] filesystem syncOnClose failed: ${synced.error}`);
          }
        }
        await safeTry(() => sandbox.close());
      }
    })();

    return closingPromise;
  }

  async function stop(): Promise<void> {
    return stopWithReason("stopped");
  }

  void boot();

  const handle: Wasm = {
    id: wasmId,
    runtime: launch.runtime,
    receive,
    on,
    stats,
    stop,
    ...(fsEnabled
      ? {
          fs: createDeferredFs(async () => {
            if (closed) throw new Error("WASM isolate is stopped");
            return sandboxReadyPromise;
          }),
        }
      : {}),
  };

  return Object.freeze(handle);
}

const defaultBackend = createWasmerBackend();

/**
 * Create a sandboxed WebAssembly isolate with `createIsolate` ergonomics.
 *
 * Defaults to locked-down JS execution (`runtime: "js"`, `network: false`,
 * `fs: false`, `env: {}`). Supports inline Python, `{ file }` sources, raw
 * WASI/WASIX `.wasm` binaries, opt-in `permissions`, and `{ pool }`.
 */
export function createWasm(source: WasmSource, options?: WasmOptions): Wasm {
  return createWasmWithBackend({ source, options, backend: defaultBackend });
}

export { isFileSource } from "./prepare";
export { WASM_FRAME_PREFIX, DEFAULT_WASM_MAX_FRAME_BYTES, encodeHostFrame, decodeGuestLine } from "./protocol";
export type { DecodedGuestLine } from "./protocol";
export type { WasmBackend, WasmLaunchSpec, WasmProcessHandle, WasmSandboxHandle } from "./backend";
