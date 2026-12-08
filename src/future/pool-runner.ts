/**
 * Internal self-healing persistent worker/isolate pool engine.
 *
 * Powers the `pool` option uniformly across `createActor`, `supervisor.spawn`,
 * `createVm`, `createWasm`, and `createIsolate` — keeping `size` warm instances
 * (`1` = persistent sidecar, `N` = warm pool), bounded FIFO queueing,
 * automatic slot replacement on crash or timeout, optional `recycleAfter` rotation,
 * and reactive `busy` / `idle` / `queue` / `start` / `msg` / `error` / `exit` events.
 * @module pool-runner
 */

import { actorErr, actorOk } from "./errors";
import { executeWithSendPolicy, hasSendPolicy } from "./send-policy";
import type {
  FutureErrorCategory,
  FutureResult,
  PoolConfig,
  PoolOption,
  PoolStateEvent,
  PoolStats,
  SendPolicy,
} from "./types";

export type ResolvedPoolConfig = {
  readonly size: number;
  readonly maxQueue: number;
  readonly timeout?: number;
  readonly recycleAfter?: number;
};

/** Normalize and validate `pool: true | number | PoolConfig`. */
export function resolvePoolConfig(option: Exclude<PoolOption, false>): ResolvedPoolConfig {
  const raw: PoolConfig =
    option === true
      ? { size: 1 }
      : typeof option === "number"
        ? { size: option }
        : option;

  const size = raw.size ?? 1;
  if (!Number.isInteger(size) || size < 1) {
    throw new Error(`pool.size must be a positive integer (got ${String(size)})`);
  }

  const maxQueue = raw.maxQueue ?? Math.max(100, size * 100);
  if (maxQueue !== Number.POSITIVE_INFINITY && (!Number.isInteger(maxQueue) || maxQueue < 0)) {
    throw new Error(`pool.maxQueue must be a non-negative integer or Infinity (got ${String(maxQueue)})`);
  }

  if (raw.timeout !== undefined && (!Number.isFinite(raw.timeout) || raw.timeout <= 0)) {
    throw new Error(`pool.timeout must be a positive finite number of milliseconds (got ${String(raw.timeout)})`);
  }

  if (raw.recycleAfter !== undefined && (!Number.isInteger(raw.recycleAfter) || raw.recycleAfter < 1)) {
    throw new Error(`pool.recycleAfter must be a positive integer (got ${String(raw.recycleAfter)})`);
  }

  return { size, maxQueue, timeout: raw.timeout, recycleAfter: raw.recycleAfter };
}

/** Underlying slot contract implemented by actor, VM, and WASM adapters. */
export type PoolSlotHandle<TMsg, TStart, TExit, TError> = {
  /** Execute one message on this slot and resolve when the slot finishes handling it. */
  readonly runJob: (msg: string, data: unknown, timeoutMs?: number, from?: unknown) => Promise<FutureResult<void>>;
  readonly onMsg: (fn: (msg: TMsg) => void) => () => void;
  readonly onStart: (fn: (ev: TStart) => void) => () => void;
  readonly onExit: (fn: (ev: TExit) => void) => () => void;
  readonly onError: (fn: (ev: TError) => void) => () => void;
  readonly stop: () => void | Promise<void>;
};

export type PoolRunner<TMsg, TStart, TExit, TError> = {
  readonly receive: {
    (msg: string, data?: unknown): FutureResult<void>;
    (msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  };
  /** Always-async submit helper used by supervisor directed/remote routing into a named pooled actor. */
  readonly dispatch: (msg: string, data: unknown, policy?: SendPolicy, from?: unknown) => Promise<FutureResult<void>>;
  readonly on: (
    event: "msg" | "start" | "busy" | "idle" | "queue" | "error" | "exit",
    fn: (payload: unknown) => void,
  ) => () => void;
  readonly stats: () => PoolStats;
  readonly stop: () => Promise<void>;
};

type SlotEntry<TMsg, TStart, TExit, TError> = {
  readonly index: number;
  handle: PoolSlotHandle<TMsg, TStart, TExit, TError>;
  busy: boolean;
  jobsHandled: number;
  alive: boolean;
  replacing: boolean;
  spawnedAt: number;
};

type QueuedJob = {
  readonly msg: string;
  readonly data: unknown;
  readonly timeoutMs?: number;
  readonly from?: unknown;
  readonly resolve: (result: FutureResult<void>) => void;
};

/**
 * Create a self-healing persistent pool/sidecar runner over any slot implementation.
 */
export function createPoolRunner<TMsg, TStart, TExit, TError>(params: {
  readonly config: ResolvedPoolConfig;
  readonly closedCategory: FutureErrorCategory;
  readonly closedMessage: string;
  readonly spawnSlot: (slotIndex: number) => PoolSlotHandle<TMsg, TStart, TExit, TError>;
  readonly makeExitEvent: (reason: string) => TExit;
}): PoolRunner<TMsg, TStart, TExit, TError> {
  const { config, closedCategory, closedMessage, spawnSlot, makeExitEvent } = params;

  let stopped = false;
  let started = false;
  let firstStartEvent: TStart | null = null;
  let wasAllBusy = false;
  let wasIdle = true;
  let completed = 0;
  let replaced = 0;

  const queue: QueuedJob[] = [];
  const slots: SlotEntry<TMsg, TStart, TExit, TError>[] = [];

  const msgListeners = new Set<(msg: TMsg) => void>();
  const startListeners = new Set<(ev: TStart) => void>();
  const busyListeners = new Set<(ev: PoolStateEvent) => void>();
  const idleListeners = new Set<(ev: PoolStateEvent) => void>();
  const queueListeners = new Set<(ev: PoolStateEvent) => void>();
  const errorListeners = new Set<(ev: TError) => void>();
  const exitListeners = new Set<(ev: TExit) => void>();

  function getStats(): PoolStats {
    let busyCount = 0;
    for (const s of slots) {
      if (s.busy) busyCount++;
    }
    return {
      size: config.size,
      busy: busyCount,
      idle: Math.max(0, config.size - busyCount),
      queued: queue.length,
      ...(Number.isFinite(config.maxQueue) ? { maxQueue: config.maxQueue } : {}),
      completed,
      replaced,
    };
  }

  function stateEvent(): PoolStateEvent {
    return { ...getStats(), timestamp: Date.now() };
  }

  function emitQueue(): void {
    if (queueListeners.size === 0) return;
    const ev = stateEvent();
    for (const fn of [...queueListeners]) fn(ev);
  }

  function checkBusyIdleTransition(): void {
    const current = getStats();
    if (current.busy > 0 || current.queued > 0) {
      wasIdle = false;
    }

    if (current.busy >= config.size && !wasAllBusy) {
      wasAllBusy = true;
      if (busyListeners.size > 0) {
        const ev = { ...current, timestamp: Date.now() };
        for (const fn of [...busyListeners]) fn(ev);
      }
    } else if (current.busy < config.size) {
      wasAllBusy = false;
    }

    if (current.busy === 0 && current.queued === 0 && !wasIdle) {
      wasIdle = true;
      if (idleListeners.size > 0) {
        const ev = { ...current, timestamp: Date.now() };
        for (const fn of [...idleListeners]) fn(ev);
      }
    }
  }

  function wireSlot(slot: SlotEntry<TMsg, TStart, TExit, TError>, handle: PoolSlotHandle<TMsg, TStart, TExit, TError>): void {
    handle.onMsg((msg) => {
      if (stopped) return;
      for (const fn of [...msgListeners]) fn(msg);
    });

    handle.onStart((ev) => {
      if (stopped) return;
      if (!started) {
        started = true;
        firstStartEvent = ev;
        for (const fn of [...startListeners]) fn(ev);
      }
    });

    handle.onError((ev) => {
      if (stopped) return;
      for (const fn of [...errorListeners]) fn(ev);
    });

    handle.onExit(() => {
      // Ignore exits from already-superseded handles or full pool shutdown
      if (stopped || slot.handle !== handle) return;
      slot.alive = false;
      // In-flight job completion handles replacement without racing
      if (slot.busy || slot.replacing) return;
      // Avoid tight crash loops when a one-shot or broken module exits immediately on boot
      const uptimeMs = Date.now() - slot.spawnedAt;
      if (slot.jobsHandled === 0 && uptimeMs < 500) return;
      replaceSlot(slot);
    });
  }

  function replaceSlot(slot: SlotEntry<TMsg, TStart, TExit, TError>, drainAfter = true): void {
    if (stopped || slot.replacing) return;
    slot.replacing = true;
    const oldHandle = slot.handle;
    replaced++;

    try {
      void oldHandle.stop();
    } catch {
      // Ignore cleanup errors on dead slot
    }

    if (stopped) return;
    const fresh = spawnSlot(slot.index);
    slot.handle = fresh;
    slot.alive = true;
    slot.busy = false;
    slot.jobsHandled = 0;
    slot.spawnedAt = Date.now();
    slot.replacing = false;
    wireSlot(slot, fresh);
    if (drainAfter) {
      drainQueue();
    }
  }

  function runOnSlot(slot: SlotEntry<TMsg, TStart, TExit, TError>, job: QueuedJob): void {
    if (stopped) {
      job.resolve(actorErr(closedCategory, closedMessage));
      return;
    }
    if (!slot.alive) {
      replaceSlot(slot, false);
    }

    slot.busy = true;
    checkBusyIdleTransition();

    const activeHandle = slot.handle;
    void activeHandle.runJob(job.msg, job.data, job.timeoutMs, job.from).then((result) => {
      const slotStillCurrent = slot.handle === activeHandle;
      if (result.isOk) {
        completed++;
        if (slotStillCurrent) slot.jobsHandled++;
      }

      // If this slot timed out, died, or hit recycleAfter, swap it for a fresh warm worker
      const needsReplace =
        !stopped &&
        slotStillCurrent &&
        (result.category === "SEND_TIMEOUT" ||
          !slot.alive ||
          (config.recycleAfter !== undefined && slot.jobsHandled >= config.recycleAfter));

      if (needsReplace) {
        replaceSlot(slot);
      } else if (slotStillCurrent) {
        slot.busy = false;
      }

      job.resolve(result);

      if (!stopped) {
        drainQueue();
        if (queue.length === 0) {
          checkBusyIdleTransition();
        }
      }
    });
  }

  function findFreeSlot(): SlotEntry<TMsg, TStart, TExit, TError> | undefined {
    for (const s of slots) {
      if (!s.busy && !s.replacing) return s;
    }
    return undefined;
  }

  function drainQueue(): void {
    if (stopped) return;
    while (queue.length > 0) {
      const free = findFreeSlot();
      if (!free) return;
      const next = queue.shift()!;
      emitQueue();
      runOnSlot(free, next);
    }
  }

  function enqueueOrRun(msg: string, data: unknown, timeoutMs?: number, from?: unknown): {
    readonly immediate: FutureResult<void>;
    readonly completion: Promise<FutureResult<void>>;
  } {
    if (stopped) {
      const err = actorErr(closedCategory, closedMessage);
      return { immediate: err, completion: Promise.resolve(err) };
    }

    const free = findFreeSlot();
    if (free) {
      let resolveJob!: (res: FutureResult<void>) => void;
      const completion = new Promise<FutureResult<void>>((res) => { resolveJob = res; });
      runOnSlot(free, { msg, data, timeoutMs, from, resolve: resolveJob });
      return { immediate: actorOk(), completion };
    }

    if (queue.length >= config.maxQueue) {
      const err = actorErr(
        "POOL_EXHAUSTED",
        `Actor pool queue is full (${config.maxQueue} pending jobs)`,
      );
      return { immediate: err, completion: Promise.resolve(err) };
    }

    let resolveJob!: (res: FutureResult<void>) => void;
    const completion = new Promise<FutureResult<void>>((res) => { resolveJob = res; });
    queue.push({ msg, data, timeoutMs, from, resolve: resolveJob });
    emitQueue();
    return { immediate: actorOk(), completion };
  }

  function dispatch(msg: string, data: unknown, policy?: SendPolicy, from?: unknown): Promise<FutureResult<void>> {
    const effectiveTimeout = policy?.timeout ?? config.timeout;
    const hasRetryDelayDefer =
      policy !== undefined &&
      (policy.retry !== undefined || policy.delay !== undefined || policy.defer !== undefined);

    if (!hasRetryDelayDefer) {
      return enqueueOrRun(msg, data, effectiveTimeout, from).completion;
    }

    let timedOutResult: FutureResult<void> | null = null;

    return executeWithSendPolicy({
      policy: {
        retry: policy!.retry,
        delay: policy!.delay,
        defer: policy!.defer,
      },
      attempt: async () => {
        const res = await enqueueOrRun(msg, data, effectiveTimeout, from).completion;
        if (res.isErr && res.category === "SEND_TIMEOUT") {
          // Timeouts are never retried (matches slang-ts superPromise semantics)
          timedOutResult = res;
          return actorOk();
        }
        return res;
      },
      timeoutMessage: `Actor pool did not finish processing within ${effectiveTimeout} ms`,
    }).then((res) => timedOutResult ?? res);
  }

  function receive(msg: string, data?: unknown): FutureResult<void>;
  function receive(msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  function receive(msg: string, data?: unknown, options?: SendPolicy): FutureResult<void> | Promise<FutureResult<void>> {
    if (options === undefined) {
      const { immediate } = enqueueOrRun(msg, data, config.timeout);
      return immediate;
    }
    if (!hasSendPolicy(options)) {
      return enqueueOrRun(msg, data, config.timeout).completion;
    }
    return dispatch(msg, data, options);
  }

  function on(
    event: "msg" | "start" | "busy" | "idle" | "queue" | "error" | "exit",
    fn: (payload: unknown) => void,
  ): () => void {
    if (stopped) return () => {};
    if (event === "msg") {
      const h = fn as (m: TMsg) => void;
      msgListeners.add(h);
      return () => msgListeners.delete(h);
    }
    if (event === "start") {
      const h = fn as (ev: TStart) => void;
      startListeners.add(h);
      if (started && firstStartEvent) {
        const snapshot = firstStartEvent;
        queueMicrotask(() => {
          if (!stopped && startListeners.has(h)) h(snapshot);
        });
      }
      return () => startListeners.delete(h);
    }
    if (event === "busy") {
      const h = fn as (ev: PoolStateEvent) => void;
      busyListeners.add(h);
      return () => busyListeners.delete(h);
    }
    if (event === "idle") {
      const h = fn as (ev: PoolStateEvent) => void;
      idleListeners.add(h);
      return () => idleListeners.delete(h);
    }
    if (event === "queue") {
      const h = fn as (ev: PoolStateEvent) => void;
      queueListeners.add(h);
      return () => queueListeners.delete(h);
    }
    if (event === "error") {
      const h = fn as (ev: TError) => void;
      errorListeners.add(h);
      return () => errorListeners.delete(h);
    }
    const h = fn as (ev: TExit) => void;
    exitListeners.add(h);
    return () => exitListeners.delete(h);
  }

  async function stop(): Promise<void> {
    if (stopped) return;
    stopped = true;

    // Reject all queued jobs cleanly
    while (queue.length > 0) {
      const queued = queue.shift()!;
      queued.resolve(actorErr(closedCategory, closedMessage));
    }

    const stops: Promise<unknown>[] = [];
    for (const slot of slots) {
      slot.alive = false;
      slot.busy = false;
      stops.push(Promise.resolve(slot.handle.stop()).catch(() => {}));
    }
    await Promise.all(stops);

    const exitEvent = makeExitEvent("stopped");
    for (const fn of [...exitListeners]) fn(exitEvent);

    msgListeners.clear();
    startListeners.clear();
    busyListeners.clear();
    idleListeners.clear();
    queueListeners.clear();
    errorListeners.clear();
    exitListeners.clear();
  }

  // Boot initial warm slots
  for (let i = 0; i < config.size; i++) {
    const handle = spawnSlot(i);
    const slot: SlotEntry<TMsg, TStart, TExit, TError> = {
      index: i,
      handle,
      busy: false,
      jobsHandled: 0,
      alive: true,
      replacing: false,
      spawnedAt: Date.now(),
    };
    slots.push(slot);
    wireSlot(slot, handle);
  }

  return Object.freeze({
    receive,
    dispatch,
    on,
    stats: getStats,
    stop,
  });
}
