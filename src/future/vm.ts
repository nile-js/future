import { fork } from "node:child_process";
import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { actorErr, actorOk } from "./errors";
import { createPoolRunner, resolvePoolConfig } from "./pool-runner";
import type { PoolSlotHandle } from "./pool-runner";
import { executeWithSendPolicy } from "./send-policy";
import { isFileSource, sanitizeNodeExecArgv } from "./source-utils";
import type {
  FutureResult,
  IsolateErrorEvent,
  IsolateExitEvent,
  IsolateStartEvent,
  MainToVmMessage,
  PoolStats,
  SendPolicy,
  Vm,
  VmEventMap,
  VmEventName,
  VmMessage,
  VmOptions,
  VmSource,
  VmToMainMessage,
} from "./types";

type SingleVmInternal = Vm & {
  readonly runJob: (msg: string, data: unknown, timeoutMs?: number) => Promise<FutureResult<void>>;
};

function createSingleVm(source: VmSource): SingleVmInternal {
  const resolvedFile = isFileSource(source) ? resolve(source.file) : undefined;
  if (resolvedFile && !existsSync(resolvedFile)) {
    throw new Error(`VM source file not found: ${resolvedFile}`);
  }

  const vmId = generateId("vm");
  const bootstrapExtension = import.meta.url.endsWith(".ts") ? "ts" : "js";
  const vmBootstrapPath = fileURLToPath(new URL(`./vm-bootstrap.${bootstrapExtension}`, import.meta.url));

  let closed = false;
  let started = false;
  let startedAt = 0;
  let completed = 0;

  const msgListeners = new Set<(msg: VmMessage) => void>();
  const startListeners = new Set<(ev: IsolateStartEvent) => void>();
  const exitListeners = new Set<(ev: IsolateExitEvent) => void>();
  const errorListeners = new Set<(ev: IsolateErrorEvent) => void>();
  const pendingAcks = new Map<string, (res: FutureResult<void>) => void>();

  function emitExit(reason: string): void {
    const event: IsolateExitEvent = { id: vmId, reason, exitedAt: Date.now() };
    for (const fn of [...exitListeners]) fn(event);
    msgListeners.clear();
    startListeners.clear();
    exitListeners.clear();
    errorListeners.clear();
  }

  function emitError(error: string): void {
    const event: IsolateErrorEvent = { id: vmId, error, timestamp: Date.now() };
    for (const fn of [...errorListeners]) fn(event);
  }

  function failPendingAcks(reason: string): void {
    for (const [ackId, resolve] of [...pendingAcks]) {
      pendingAcks.delete(ackId);
      resolve(actorErr("ISOLATE_CLOSED", reason));
    }
  }

  type SubprocessHandle = {
    readonly send: (msg: MainToVmMessage) => void;
    readonly kill: () => void;
  };

  function handleUnexpectedExit(
    code: number | null | undefined,
    signal: NodeJS.Signals | number | null | undefined,
  ): void {
    if (!closed) {
      const reason = `subprocess_exit(code=${code ?? "null"},signal=${signal ?? "null"})`;
      console.error(
        `[vm ${vmId}] subprocess exited unexpectedly (code=${code ?? "null"}, signal=${signal ?? "null"}); vm stopped`,
      );
      closed = true;
      failPendingAcks(`VM ${vmId} stopped`);
      emitExit(reason);
    }
  }

  function spawnVmProcess(): SubprocessHandle {
    const isBun = typeof (globalThis as { readonly Bun?: unknown }).Bun !== "undefined";
    if (isBun) {
      const proc = Bun.spawn({
        cmd: ["bun", vmBootstrapPath],
        ipc: (message) => handleVmMessage(message),
        serialization: "json",
        onExit: (_proc, code, signal) => handleUnexpectedExit(code, signal),
      });
      return {
        send: (msg) => proc.send(msg),
        kill: () => proc.kill(),
      };
    }

    const proc = fork(vmBootstrapPath, [], {
      execArgv: sanitizeNodeExecArgv(process.execArgv),
      serialization: "json",
    });
    proc.on("message", (message) => handleVmMessage(message));
    proc.on("exit", (code, signal) => handleUnexpectedExit(code, signal));
    return {
      send: (msg) => {
        if (proc.connected) proc.send(msg);
      },
      kill: () => {
        if (proc.connected) proc.disconnect();
        proc.kill();
      },
    };
  }

  const child = spawnVmProcess();

  function handleVmMessage(raw: unknown): void {
    const msg = raw as VmToMainMessage;
    switch (msg.type) {
      case "READY": {
        if (closed || started) return;
        started = true;
        startedAt = Date.now();
        const event: IsolateStartEvent = { id: vmId, startedAt };
        for (const fn of [...startListeners]) fn(event);
        break;
      }
      case "SEND": {
        if (closed) return;
        const message: VmMessage = { msg: msg.msg, data: msg.data, from: vmId };
        for (const fn of [...msgListeners]) fn(message);
        break;
      }
      case "MSG_DONE": {
        const resolve = pendingAcks.get(msg.ackId);
        if (resolve) {
          pendingAcks.delete(msg.ackId);
          completed++;
          resolve(actorOk());
        }
        break;
      }
      case "ERROR": {
        if (!closed) {
          console.error(`[vm ${vmId}] error: ${msg.error}`);
          emitError(msg.error);
          void stopWithReason(`error: ${msg.error}`);
        }
        break;
      }
      case "CLOSED": {
        if (!closed) {
          closed = true;
          failPendingAcks(`VM ${vmId} stopped`);
          emitExit("closed");
        }
        break;
      }
    }
  }

  function deliverSync(msg: string, data?: unknown): FutureResult<void> {
    if (closed) {
      return actorErr("ISOLATE_CLOSED", `VM ${vmId} is stopped`);
    }
    const envelope: VmMessage = { msg, ...(data !== undefined ? { data } : {}), from: "host" };
    child.send({ type: "MSG", msg: envelope } satisfies MainToVmMessage);
    return actorOk();
  }

  function deliverWithAck(msg: string, data: unknown, signal?: AbortSignal): Promise<FutureResult<void>> {
    if (closed) {
      return Promise.resolve(actorErr("ISOLATE_CLOSED", `VM ${vmId} is stopped`));
    }
    return new Promise<FutureResult<void>>((resolve) => {
      const ackId = generateId("vm-ack");
      const onAbort = () => {
        pendingAcks.delete(ackId);
        resolve(actorErr("SEND_TIMEOUT", `VM ${vmId} did not finish processing in time`));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      pendingAcks.set(ackId, (res) => {
        signal?.removeEventListener("abort", onAbort);
        resolve(res);
      });
      const envelope: VmMessage = { msg, ...(data !== undefined ? { data } : {}), from: "host" };
      child.send({ type: "MSG", msg: envelope, ackId } satisfies MainToVmMessage);
    });
  }

  function runJob(msg: string, data: unknown, timeoutMs?: number): Promise<FutureResult<void>> {
    if (timeoutMs === undefined) {
      return deliverWithAck(msg, data);
    }
    return executeWithSendPolicy({
      policy: { timeout: timeoutMs },
      attempt: (signal) => deliverWithAck(msg, data, signal),
      onTimeout: () => { void stopWithReason("message_timeout"); },
      timeoutMessage: `VM ${vmId} did not finish processing within ${timeoutMs} ms`,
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
      timeoutMessage: `VM ${vmId} did not finish processing within ${options.timeout} ms`,
    });
  }

  function on<K extends VmEventName>(event: K, fn: (payload: VmEventMap[K]) => void): () => void {
    if (closed) return () => {};
    if (event === "msg") {
      const handler = fn as (payload: VmMessage) => void;
      msgListeners.add(handler);
      return () => msgListeners.delete(handler);
    }
    if (event === "start") {
      const handler = fn as (payload: IsolateStartEvent) => void;
      startListeners.add(handler);
      if (started) {
        const snapshot: IsolateStartEvent = { id: vmId, startedAt };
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
    // Singletons do not queue; busy/idle/queue events activate with `{ pool }`
    return () => {};
  }

  function stats(): PoolStats {
    const isBusy = pendingAcks.size > 0 ? 1 : 0;
    return { size: 1, busy: isBusy, idle: 1 - isBusy, queued: 0, completed, replaced: 0 };
  }

  async function stopWithReason(reason: string): Promise<void> {
    if (closed) return;
    closed = true;
    failPendingAcks(`VM ${vmId} stopped`);
    child.send({ type: "CLOSE" } satisfies MainToVmMessage);
    child.kill();
    emitExit(reason);
  }

  async function stop(): Promise<void> {
    return stopWithReason("stopped");
  }

  const callbackSource = resolvedFile
    ? undefined
    : typeof source === "string"
      ? source
      : (source as Exclude<VmSource, { file: string } | string>).toString();

  const initMsg: MainToVmMessage = resolvedFile
    ? { type: "INIT", vmId, file: resolvedFile }
    : { type: "INIT", vmId, callback: callbackSource };
  child.send(initMsg);

  return Object.freeze({ id: vmId, receive, on, stats, stop, runJob });
}

/**
 * createVm — isolated OS subprocess for untrusted code.
 *
 * Accepts an inline callback (default), stringified handler source, or `{ file }`.
 * Pass `{ pool: true | number | PoolConfig }` for a persistent queued sidecar or warm VM pool.
 */
export function createVm(source: VmSource, options?: VmOptions): Vm {
  if (!options?.pool) {
    const single = createSingleVm(source);
    return Object.freeze({
      id: single.id,
      receive: single.receive,
      on: single.on,
      stats: single.stats,
      stop: single.stop,
    });
  }

  const poolConfig = resolvePoolConfig(options.pool);
  const poolId = generateId("vm-pool");

  const runner = createPoolRunner<VmMessage, IsolateStartEvent, IsolateExitEvent, IsolateErrorEvent>({
    config: poolConfig,
    closedCategory: "ISOLATE_CLOSED",
    closedMessage: `VM pool ${poolId} is stopped`,
    spawnSlot: (): PoolSlotHandle<VmMessage, IsolateStartEvent, IsolateExitEvent, IsolateErrorEvent> => {
      const slot = createSingleVm(source);
      return {
        runJob: (msg, data, timeoutMs) => slot.runJob(msg, data, timeoutMs),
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
    receive: runner.receive,
    on: <K extends VmEventName>(event: K, fn: (payload: VmEventMap[K]) => void) =>
      runner.on(event, fn as (payload: unknown) => void),
    stats: runner.stats,
    stop: runner.stop,
  });
}

let idCounter = 0;
function generateId(prefix: string): string {
  return `${prefix}-${Date.now()}-${++idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}
