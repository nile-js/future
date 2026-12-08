/**
 * Worker thread entry point for @nilejs/future actors.
 * Receives INIT → reconstructs callback. SPAWN → runs callback with self+ctx.
 * Handles WRITE_GRANTED, INBOX, RESOURCE_*, CHILD_*, TERMINATE from main thread.
 * @module worker-bootstrap
 */

import { pathToFileURL } from "node:url";
import { parentPort, workerData } from "node:worker_threads";
import { Ok, safeTry, superPromise } from "slang-ts";
import type { Executor, SuperPromise, SuperPromiseOptions } from "slang-ts";
import { useSharedBox } from "./actor";
import { match } from "./match-msg";
import { watchTaskSettlement } from "./task-notify";
import { actorErr, actorFail, actorOk, toFutureError } from "./errors";
import { runFanOut } from "./fan-out";
import { createFormatUtils } from "./fmt-utils";
import { executeWithSendPolicy, hasSendPolicy } from "./send-policy";
import { formatIsolatedRuntimeError, hasDangerousCallbackPattern, isFileSource } from "./source-utils";
import type {
  ActorAddress, ActorCallback, ActorContext, ActorRef, ActorSelf, ActorSource, ActorTarget,
  Capability, CapabilityConstraints, CapabilityResultMessage, ChainableReader,
  ChildSpawnErrorMessage, ChildSpawnedMessage, DataRef, FanOutOptions, FanOutPolicy, FanOutReport,
  FmtType, FutureError, FutureResult, InboxMessage, Lock, Message,
  RequestResultMessage, SendOptions, SendPolicy, SendResultMessage, StateResultMessage,
  WorkerInitPayload, WorkerSpawnPayload, WriteGrantedMessage, WriteOptions,
} from "./types";

if (!parentPort) throw new Error("worker-bootstrap must run inside a worker thread");

// Serialized actor callbacks have no outer scope, so message-dispatch helpers
// must be globals: bare `match` passes callback validation, `globalThis` does not.
Object.assign(globalThis, { match });

// --- Internal types ---

type IncomingMessage =
  | WorkerInitPayload | WorkerSpawnPayload | WriteGrantedMessage | InboxMessage
  | { readonly type: "TERMINATE" }
  | { readonly type: "RESOURCE_RESPONSE"; readonly id: string; readonly result: unknown }
  | { readonly type: "RESOURCE_ERROR"; readonly id: string; readonly error: string }
  | ChildSpawnedMessage | ChildSpawnErrorMessage | SendResultMessage | RequestResultMessage
  | CapabilityResultMessage | StateResultMessage;

type PendingEntry = {
  resolve: (value: unknown) => void;
  reject: (error: string) => void;
  timer: ReturnType<typeof setTimeout> | null;
};

// --- Mutable state ---

let actorId: string;
let actorNumId = 0;
let actorAddress: ActorAddress;
let clusterName: string | undefined;
let dataActorAddress: ActorAddress | undefined;
let callback: ActorCallback | undefined;
let cachedSelf: ActorSelf | undefined;
let cachedCtx: ActorContext | undefined;
let config: WorkerInitPayload["config"];
let isCancelled = false;
let sab: SharedArrayBuffer;
let sabBytes: Uint8Array;
let slotView: Int32Array | null = null;
let writeCursor = 0;
const sharedEncoder = new TextEncoder();

const pendingResourceRequests = new Map<string, PendingEntry>();
let pendingWrite: { resolve: (lock: Lock) => void; reject: (error: string) => void } | null = null;
const pendingChildSpawns = new Map<string, PendingEntry>();
/** Directed sends awaiting SEND_RESULT from the supervisor (typed ActorError). */
const pendingSends = new Map<string, {
  resolve: () => void;
  reject: (error: FutureError) => void;
  timer: ReturnType<typeof setTimeout> | null;
}>();
/** Internal data-ref fetches awaiting REQUEST_RESULT. */
const pendingRequests = new Map<string, {
  resolve: (result: FutureResult<Message>) => void;
  timer: ReturnType<typeof setTimeout> | null;
}>();
/** Capability share/transfer/extend awaiting CAPABILITY_RESULT. */
const pendingCapabilityOps = new Map<string, {
  resolve: (result: FutureResult<Capability | undefined>) => void;
  timer: ReturnType<typeof setTimeout> | null;
}>();
/** Durable state ops awaiting STATE_RESULT. */
const pendingStateOps = new Map<string, {
  resolve: (result: FutureResult<{ value?: unknown; keys?: readonly string[] }>) => void;
  timer: ReturnType<typeof setTimeout> | null;
}>();
/** Actor-owned SuperPromises by task name — aborted on TERMINATE. */
const ownedTasks = new Map<string, SuperPromise<unknown>>();

/**
 * Settle-notification for owned tasks.
 * Uncloneable values yield an error envelope, never an unhandled rejection.
 */
const taskWatcher = watchTaskSettlement({
  send: (envelope) => postToMain({ type: "SEND", msg: "task-settled", data: envelope }),
  onUndeliverable: (name) => {
    postToMain({
      type: "SEND", msg: "task-settled",
      data: { name, ok: false, error: "task result not cloneable" },
    });
  },
  onSettled: (name) => ownedTasks.delete(name),
});

// --- Port helper ---

const port = parentPort!;

function postToMain(msg: Record<string, unknown>): void {
  port.postMessage(msg);
}

// --- FormatUtils (shared with the supervisor; see fmt-utils.ts) ---

// --- ActorSelf ---

/** ActorRef and ActorAddress both name an actor; supervision APIs take either. */
const isActorTarget = (value: unknown): value is ActorTarget =>
  typeof value === "object"
  && value !== null
  && ("address" in value || ("node" in value && "actor" in value));

const toAddress = (target: ActorTarget): ActorAddress =>
  "address" in target ? target.address : target;

function createActorSelf(): ActorSelf {
  function send(target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
  function send(msg: string, data?: unknown): FutureResult<void>;
  function send(msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  function send(
    first: ActorTarget | string,
    second?: unknown,
    third?: unknown,
    fourth?: SendPolicy,
  ): FutureResult<void> | Promise<FutureResult<void>> {
    if (isActorTarget(first)) {
      if (!cachedCtx) {
        return Promise.resolve(actorErr("ACTOR_STOPPED", `Actor ${actorId} is not ready`));
      }
      return cachedCtx.send(first, String(second), third, fourth);
    }
    if (third !== undefined) {
      if (!cachedCtx) {
        return Promise.resolve(actorErr("ACTOR_STOPPED", `Actor ${actorId} is not ready`));
      }
      return cachedCtx.send(first, second, third as SendOptions);
    }
    if (isCancelled) return actorErr("ACTOR_STOPPED", `Actor ${actorId} is stopped`);
    postToMain({ type: "SEND", msg: first, data: second });
    return actorOk();
  }

  function receive(msg: string, data?: unknown): FutureResult<void> {
    if (isCancelled) return actorErr("ACTOR_STOPPED", `Actor ${actorId} is stopped`);
    const selfMessage: Message = { msg, ...(data !== undefined ? { data } : {}), from: actorAddress };
    queueMicrotask(() => {
      if (!isCancelled) handleIncomingMsg(selfMessage);
    });
    return actorOk();
  }

  return {
    id: actorId,
    address: actorAddress,
    send,
    receive,
  };
}

// --- Resource proxy ---

function createResourcesProxy(): ActorContext["resources"] {
  return new Proxy(
    {} as Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>>,
    {
      get: (_t, resource: string) => new Proxy(
        {} as Record<string, (...args: unknown[]) => Promise<unknown>>,
        {
          get: (_t, method: string) => (...args: unknown[]) =>
            new Promise<unknown>((resolve, reject) => {
              const id = `${resource}.${method}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
              const timeout = config.timeouts?.defaultLeaseMs ?? 30_000;
              const timer = setTimeout(() => {
                pendingResourceRequests.delete(id);
                reject(`Resource request timeout: ${resource}.${method}`);
              }, timeout);
              pendingResourceRequests.set(id, { resolve, reject, timer });
              postToMain({ type: "RESOURCE_REQUEST", id, resource, method, args: args[0] });
            }),
        },
      ),
    },
  );
}

// --- ActorContext ---

function createActorContext(): ActorContext {
  const fmt = createFormatUtils();
  const resources = createResourcesProxy();
  const decoder = new TextDecoder();

  /** Internal round-trip used only by cluster data references. */
  const requestDataActor = (
    to: ActorRef | ActorAddress,
    msg: string,
    data?: unknown,
    options?: { readonly timeoutMs?: number },
  ): Promise<FutureResult<Message>> => new Promise((resolve) => {
    const target = toAddress(to);
    const requestId = `request-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    const timeoutMs = options?.timeoutMs ?? 5000;
    const timer = setTimeout(() => {
      pendingRequests.delete(requestId);
      resolve(actorFail<Message>("SEND_TIMEOUT", `Timed out waiting for data node ${target.node}`));
    }, timeoutMs + 1000);
    pendingRequests.set(requestId, { resolve, timer });
    try {
      postToMain({ type: "REQUEST", requestId, to: target, msg, data, timeoutMs });
    } catch (error) {
      clearTimeout(timer);
      pendingRequests.delete(requestId);
      resolve(actorFail<Message>("DELIVERY_FAILED", error instanceof Error ? error.message : String(error)));
    }
  });

  const capabilityOp = (
    op: "share" | "transfer" | "extend",
    capabilityId: string,
    to?: ActorRef | ActorAddress,
    constraints?: CapabilityConstraints,
  ): Promise<FutureResult<Capability | undefined>> =>
    new Promise((resolve) => {
      const requestId = `capability-${Date.now()}-${Math.random().toString(36).slice(2)}`;
      const timer = setTimeout(() => {
        pendingCapabilityOps.delete(requestId);
        resolve(actorFail<Capability | undefined>("SEND_TIMEOUT", "Capability operation timed out"));
      }, 5000);
      pendingCapabilityOps.set(requestId, { resolve, timer });
      try {
        postToMain({
          type: "CAPABILITY_OP",
          requestId,
          op,
          capabilityId,
          to: to ? toAddress(to) : undefined,
          constraints,
        });
      } catch (error) {
        clearTimeout(timer);
        pendingCapabilityOps.delete(requestId);
        resolve(actorFail<Capability | undefined>(
          "DELIVERY_FAILED",
          error instanceof Error ? error.message : String(error),
        ));
      }
    });

  const stateOp = (
    op: "get" | "set" | "delete" | "keys",
    key?: string,
    value?: unknown,
  ): Promise<FutureResult<{ value?: unknown; keys?: readonly string[] }>> =>
    new Promise((resolve) => {
      const requestId = `state-${Date.now()}-${Math.random().toString(36).slice(2)}`;
      const timer = setTimeout(() => {
        pendingStateOps.delete(requestId);
        resolve(actorFail<{ value?: unknown; keys?: readonly string[] }>("DELIVERY_FAILED", "State operation timed out"));
      }, 5000);
      pendingStateOps.set(requestId, { resolve, timer });
      try {
        postToMain({ type: "STATE_OP", requestId, op, key, value });
      } catch (error) {
        clearTimeout(timer);
        pendingStateOps.delete(requestId);
        resolve(actorFail<{ value?: unknown; keys?: readonly string[] }>(
          "DELIVERY_FAILED",
          error instanceof Error ? error.message : String(error),
        ));
      }
    });

  const sendDirectedOnce = (
    target: ActorAddress,
    msg: string,
    data: unknown,
    timeoutOverrideMs?: number,
  ): Promise<FutureResult<void>> => new Promise<FutureResult<void>>((resolve) => {
    const requestId = `send-${Date.now()}-${Math.random().toString(36).slice(2)}`;
    const timeout = timeoutOverrideMs ?? config.timeouts?.defaultLeaseMs ?? 5000;
    const timer = setTimeout(() => {
      pendingSends.delete(requestId);
      resolve(actorErr("SEND_TIMEOUT", `Timed out sending to ${target.node}/${target.actor}`));
    }, timeout);
    pendingSends.set(requestId, {
      resolve: () => resolve(actorOk()),
      reject: (error) => resolve(actorErr(error.category, error.message)),
      timer,
    });
    try {
      postToMain({
        type: "SEND_TO",
        requestId,
        to: target,
        msg,
        data,
        ...(timeoutOverrideMs !== undefined ? { timeoutMs: timeoutOverrideMs } : {}),
      });
    } catch (error) {
      clearTimeout(timer);
      pendingSends.delete(requestId);
      resolve(actorErr("DELIVERY_FAILED", error instanceof Error ? error.message : String(error)));
    }
  });

  function sendDirected(target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
  function sendDirected(msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  function sendDirected(
    first: ActorTarget | string,
    second: unknown,
    third?: unknown,
    fourth?: SendPolicy,
  ): Promise<FutureResult<void>> {
    let targetInput: ActorTarget | undefined;
    let msg: string;
    let data: unknown;
    let policy: SendPolicy | undefined;

    if (isActorTarget(first)) {
      targetInput = first;
      msg = String(second);
      data = third;
      policy = fourth;
    } else {
      const options = third as SendOptions | undefined;
      if (!options?.to) {
        return Promise.resolve(actorErr("INVALID_INPUT", "send() requires a target actor or options.to"));
      }
      targetInput = options.to;
      msg = first;
      data = second;
      policy = options;
    }

    const target = toAddress(targetInput);
    if (!policy || !hasSendPolicy(policy)) {
      return sendDirectedOnce(target, msg, data);
    }
    return executeWithSendPolicy({
      policy,
      attempt: () => sendDirectedOnce(target, msg, data, policy.timeout),
      timeoutMessage: `Timed out sending to ${target.node}/${target.actor}`,
    });
  }

  const readFromSab = (msg: Message): ChainableReader | null => {
    if (!msg.handle) return null;
    const boxSize = Number(config.memory.boxSize);
    const offset = msg.handle.boxIndex * boxSize;
    const knownLen = msg.handle.byteLength;
    const rawView = knownLen !== undefined
      ? sabBytes.subarray(offset, offset + Math.min(knownLen, boxSize))
      : sabBytes.subarray(offset, offset + boxSize);
    const textBytes = (): Uint8Array => {
      if (knownLen !== undefined) return rawView;
      let end = rawView.length;
      while (end > 0 && rawView[end - 1] === 0) end--;
      return rawView.subarray(0, end);
    };
    return {
      json: () => JSON.parse(decoder.decode(textBytes())),
      string: () => decoder.decode(textBytes()),
      binary: () => rawView.slice(),
      cbor: () => { throw new Error("CBOR not implemented"); },
      raw: () => rawView,
    };
  };

  const writePayloadIntoBox = (
    boxIndex: number,
    sourceStr: string | undefined,
    sourceBytes: Uint8Array | undefined,
  ): number => {
    const boxSize = Number(config.memory.boxSize);
    const offset = boxIndex * boxSize;
    if (sourceBytes !== undefined) {
      const writeLen = Math.min(sourceBytes.length, boxSize);
      sabBytes.set(sourceBytes.subarray(0, writeLen), offset);
      return writeLen;
    }
    const { written } = sharedEncoder.encodeInto(
      sourceStr!,
      sabBytes.subarray(offset, offset + boxSize),
    );
    return written;
  };

  const releaseBox = (handle: Lock): void => {
    postToMain({ type: "RELEASE", lock: handle });
  };

  const capabilityId = (capability: Capability | string): string =>
    typeof capability === "string" ? capability : capability.id;

  return {
    heartbeat: () => postToMain({ type: "HEARTBEAT" }),
    stop: () => {
      isCancelled = true;
      postToMain({ type: "TERMINATE" });
      process.exit(0);
    },
    get isCancelled() { return isCancelled; },

    /**
     * Write a Tier 2 shared-memory payload.
     * Fast path claims a FREE slot atomically (2 hops total, zero intermediate buffer);
     * falls back to the supervisor FIFO write queue when every slot is busy.
     */
    write: (msg: string, rawData: unknown, options?: WriteOptions): Promise<FutureResult<Lock>> => {
      const inferredType: FmtType = options?.type ?? (
        rawData instanceof Uint8Array
          ? "binary"
          : typeof rawData === "string"
            ? "string"
            : "json"
      );
      const share = options?.share ?? "owner";

      let sourceStr: string | undefined;
      let sourceBytes: Uint8Array | undefined;
      const prepared = safeTry((): void => {
        if (rawData instanceof Uint8Array) {
          sourceBytes = rawData;
        } else if (inferredType === "string") {
          sourceStr = String(rawData);
        } else if (inferredType === "cbor") {
          sourceBytes = fmt.cbor.encode(rawData);
        } else {
          const json = JSON.stringify(rawData);
          if (json === undefined) throw new Error("Value is not JSON-serializable");
          sourceStr = json;
        }
      });
      if (prepared.isErr) {
        return Promise.resolve(actorFail<Lock>("INVALID_INPUT", `Could not encode payload for write: ${prepared.error}`));
      }

      // Fast path: atomically claim a FREE slot and write directly into the SAB (2 hops)
      if (slotView !== null) {
        const poolSize = config.memory.poolSize;
        const start = writeCursor++ % poolSize;
        for (let k = 0; k < poolSize; k++) {
          const idx = (start + k) % poolSize;
          const base = idx * 3;
          if (Atomics.compareExchange(slotView, base, 0, 1) === 0) {
            Atomics.store(slotView, base + 2, actorNumId);
            const epoch = Atomics.add(slotView, base + 1, 1) + 1;
            const writeLen = writePayloadIntoBox(idx, sourceStr, sourceBytes);
            Atomics.store(slotView, base, 2);
            const committed: Lock = { boxIndex: idx, epoch, byteLength: writeLen };
            postToMain({ type: "FAST_COMMIT", lock: committed, msg, fmt: inferredType, share });
            return Promise.resolve(Ok(committed) as FutureResult<Lock>);
          }
        }
      }

      // Slow path: pool is full — enqueue on supervisor FIFO write queue
      return new Promise<FutureResult<Lock>>((resolve) => {
        pendingWrite = {
          resolve: (lock) => {
            const writeLen = writePayloadIntoBox(lock.boxIndex, sourceStr, sourceBytes);
            const committed: Lock = { boxIndex: lock.boxIndex, epoch: lock.epoch, byteLength: writeLen };
            postToMain({ type: "COMMIT", lock: committed, byteLength: writeLen });
            resolve(Ok(committed) as FutureResult<Lock>);
          },
          reject: (err) => resolve(actorFail<Lock>("POOL_EXHAUSTED", err)),
        };
        postToMain({ type: "WRITE_REQUEST", msg, fmt: inferredType, share });
      });
    },

    read: readFromSab,
    release: releaseBox,
    use: <R>(msg: Message, fn: (reader: ChainableReader) => R): FutureResult<R> =>
      useSharedBox({ msg, read: readFromSab, release: releaseBox, fn }),

    resources,
    link: (actor) => postToMain({ type: "LINK", address: toAddress(actor) }),
    monitor: (actor) => postToMain({ type: "MONITOR", address: toAddress(actor) }),
    send: sendDirected,

    state: {
      get: async (key) => {
        const result = await stateOp("get", key);
        if (result.isOk) return Ok(result.value.value) as FutureResult<unknown>;
        const err = toFutureError(result);
        return actorFail<unknown>(err.category, err.message);
      },
      set: async (key, value) => {
        const result = await stateOp("set", key, value);
        if (result.isOk) return actorOk();
        const err = toFutureError(result);
        return actorFail<void>(err.category, err.message);
      },
      delete: async (key) => {
        const result = await stateOp("delete", key);
        if (result.isOk) return actorOk();
        const err = toFutureError(result);
        return actorFail<void>(err.category, err.message);
      },
      keys: async () => {
        const result = await stateOp("keys");
        if (result.isOk) return Ok(result.value.keys ?? []) as FutureResult<readonly string[]>;
        const err = toFutureError(result);
        return actorFail<readonly string[]>(err.category, err.message);
      },
    },

    data: {
      put: async (value, options) => {
        if (!dataActorAddress) {
          return actorFail<DataRef>("CLUSTER_MISMATCH", "Data references require a supervisor cluster");
        }
        const key = `data-${Date.now()}-${Math.random().toString(36).slice(2)}`;
        const result = await requestDataActor(
          dataActorAddress,
          "__data_put",
          { key, value, ttlMs: options?.ttlMs },
          { timeoutMs: 5000 },
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<DataRef>(err.category, err.message);
        }
        const reply = result.value.data as { ok?: boolean; error?: string };
        if (!reply?.ok) return actorFail<DataRef>("DELIVERY_FAILED", reply?.error ?? "Could not store data value");
        return Ok({
          cluster: dataActorAddress.cluster!,
          node: dataActorAddress.node,
          actor: dataActorAddress.actor,
          key,
        }) as FutureResult<DataRef>;
      },
      get: async (ref) => {
        if (!dataActorAddress) {
          return actorFail<unknown>("CLUSTER_MISMATCH", "Data references require a supervisor cluster");
        }
        const result = await requestDataActor(
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_get",
          { key: ref.key },
          { timeoutMs: 5000 },
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<unknown>(err.category, err.message);
        }
        const reply = result.value.data as { found?: boolean; value?: unknown };
        if (!reply?.found) return actorFail<unknown>("DATA_NOT_FOUND", `Data key not found: ${ref.key}`);
        return Ok(reply.value) as FutureResult<unknown>;
      },
      delete: async (ref) => {
        if (!dataActorAddress) {
          return actorFail<void>("CLUSTER_MISMATCH", "Data references require a supervisor cluster");
        }
        const result = await requestDataActor(
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_delete",
          { key: ref.key },
          { timeoutMs: 5000 },
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<void>(err.category, err.message);
        }
        const reply = result.value.data as { deleted?: boolean };
        if (!reply?.deleted) return actorFail<void>("DATA_NOT_FOUND", `Data key not found: ${ref.key}`);
        return actorOk();
      },
    },

    capabilities: {
      share: async (capability, to) => {
        const result = await capabilityOp("share", capabilityId(capability), to);
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<Capability>(err.category, err.message);
        }
        if (!result.value) return actorFail<Capability>("DELIVERY_FAILED", "Missing capability result");
        return Ok(result.value) as FutureResult<Capability>;
      },
      transfer: async (capability, to) => {
        const result = await capabilityOp("transfer", capabilityId(capability), to);
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<void>(err.category, err.message);
        }
        return actorOk();
      },
      extend: async (capability, constraints) => {
        const result = await capabilityOp("extend", capabilityId(capability), undefined, constraints);
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<Capability>(err.category, err.message);
        }
        if (!result.value) return actorFail<Capability>("DELIVERY_FAILED", "Missing capability result");
        return Ok(result.value) as FutureResult<Capability>;
      },
    },

    fanOut: ((
      first: readonly ActorTarget[] | string,
      second: unknown,
      third?: unknown,
      fourth?: FanOutPolicy,
    ): Promise<FanOutReport> => {
      if (Array.isArray(first)) {
        const msg = String(second);
        const options: FanOutOptions = { ...(fourth ?? {}), to: first };
        return runFanOut({
          data: third,
          options,
          send: (target, payload) => sendDirected(target, msg, payload),
        });
      }
      const msg = first as string;
      const options = third as FanOutOptions;
      return runFanOut({
        data: second,
        options,
        send: (target, payload) => sendDirected(target, msg, payload),
      });
    }) as ActorContext["fanOut"],

    spawn: (childSource: ActorSource): Promise<ActorRef> =>
      new Promise<ActorRef>((resolve, reject) => {
        const requestId = `child-spawn-${Date.now()}-${Math.random().toString(36).slice(2)}`;
        const timeout = config.timeouts?.defaultLeaseMs ?? 5000;
        const timer = setTimeout(() => {
          if (pendingChildSpawns.has(requestId)) {
            pendingChildSpawns.delete(requestId);
            reject("Child spawn timeout");
          }
        }, timeout);
        pendingChildSpawns.set(requestId, {
          resolve: (value) => {
            const child = value as { readonly id: string; readonly address: ActorAddress };
            resolve(createChildActorRef(child.id, child.address));
          },
          reject,
          timer,
        });
        postToMain({
          type: "SPAWN_CHILD",
          requestId,
          ...(isFileSource(childSource)
            ? { file: childSource.file }
            : { callback: childSource.toString() }),
          config: {},
          cluster: clusterName,
        });
      }),

    fmt,
    match,
    task: <T>(name: string, executor: Executor<T>, options?: SuperPromiseOptions): SuperPromise<T> => {
      const prev = ownedTasks.get(name);
      if (prev) { prev.abort(); ownedTasks.delete(name); }
      const sp = superPromise(executor, options);
      ownedTasks.set(name, sp as SuperPromise<unknown>);
      taskWatcher.watch(name, sp);
      return sp;
    },
    stopTask: (name: string): boolean => {
      const sp = ownedTasks.get(name);
      if (!sp) return false;
      sp.abort();
      ownedTasks.delete(name);
      return true;
    },
  };
}

// --- Child ActorRef ---

function createChildActorRef(childId: string, address: ActorAddress): ActorRef {
  const throwCtx = () => { throw new Error("Not available in worker context"); };
  function receive(msg: string, data?: unknown): FutureResult<void>;
  function receive(msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  function receive(msg: string, data?: unknown, options?: SendPolicy): FutureResult<void> | Promise<FutureResult<void>> {
    if (options !== undefined && cachedCtx) {
      return cachedCtx.send(msg, data, { ...options, to: address });
    }
    postToMain({ type: "CHILD_MESSAGE", childId, data: { msg, data, from: actorAddress } });
    return actorOk();
  }
  return {
    id: childId,
    address,
    receive,
    on: throwCtx,
    stats: () => ({ size: 1, busy: 0, idle: 1, queued: 0, completed: 0, replaced: 0 }),
    stop: () => {
      postToMain({ type: "TERMINATE_CHILD", childId });
      return Promise.resolve();
    },
    read: throwCtx,
    release: throwCtx,
    use: () => actorFail("INVALID_INPUT", "Shared-memory read on child handles is not available in worker context"),
    getDiagnostics: () => actorFail("INVALID_INPUT", "Diagnostics are not available in worker context"),
    link: (other) => postToMain({ type: "LINK", address: toAddress(other), fromId: childId }),
    monitor: (other) => postToMain({ type: "MONITOR", address: toAddress(other), fromId: childId }),
  };
}

// --- Cleanup ---

function rejectAllPending(reason: string): void {
  if (pendingWrite) { pendingWrite.reject(reason); pendingWrite = null; }
  for (const [, p] of pendingResourceRequests) { if (p.timer) clearTimeout(p.timer); p.reject(reason); }
  pendingResourceRequests.clear();
  for (const [, p] of pendingChildSpawns) { if (p.timer) clearTimeout(p.timer); p.reject(reason); }
  pendingChildSpawns.clear();
  for (const [, p] of pendingSends) {
    if (p.timer) clearTimeout(p.timer);
    p.reject({ category: "ACTOR_STOPPED", message: reason });
  }
  pendingSends.clear();
  for (const [, p] of pendingRequests) {
    if (p.timer) clearTimeout(p.timer);
    p.resolve(actorFail<Message>("ACTOR_STOPPED", reason));
  }
  pendingRequests.clear();
  for (const [, p] of pendingCapabilityOps) {
    if (p.timer) clearTimeout(p.timer);
    p.resolve(actorFail<Capability | undefined>("ACTOR_STOPPED", reason));
  }
  pendingCapabilityOps.clear();
  for (const [, p] of pendingStateOps) {
    if (p.timer) clearTimeout(p.timer);
    p.resolve(actorFail<{ value?: unknown; keys?: readonly string[] }>("ACTOR_STOPPED", reason));
  }
  pendingStateOps.clear();
}

// --- Message handlers ---

async function handleInit(msg: WorkerInitPayload): Promise<void> {
  actorId = msg.actorId;
  actorNumId = msg.actorNumId ?? 0;
  actorAddress = msg.address;
  clusterName = msg.cluster;
  dataActorAddress = msg.dataActor;
  config = msg.config;
  const initData = workerData as { readonly sab: SharedArrayBuffer; readonly slotSab?: SharedArrayBuffer };
  sab = initData.sab;
  sabBytes = new Uint8Array(sab);
  slotView = initData.slotSab ? new Int32Array(initData.slotSab) : null;

  if (msg.config.dataCache) {
    const { createDataCache } = await import("./data-cache");
    Object.assign(globalThis, {
      dataCache: createDataCache(msg.config.dataCache),
      __dataReply: (m: Message, data?: unknown) => {
        if (m.id) postToMain({ type: "REPLY", id: m.id, data });
      },
    });
  }

  cachedSelf = createActorSelf();
  cachedCtx = createActorContext();

  if (msg.file) {
    const loaded = await safeTry(async () => {
      const mod = (await import(pathToFileURL(msg.file!).href)) as {
        default?: unknown;
        actor?: unknown;
        onMessage?: unknown;
      };
      return mod.default ?? mod.actor ?? mod.onMessage;
    });
    if (loaded.isErr || typeof loaded.value !== "function") {
      const detail = loaded.isErr
        ? loaded.error
        : `File ${msg.file} must export a default handler function`;
      postToMain({ type: "ERROR", error: detail });
      process.exit(1);
      return;
    }
    callback = loaded.value as ActorCallback;
  } else if (msg.callback) {
    if (hasDangerousCallbackPattern(msg.callback)) {
      postToMain({ type: "ERROR", error: "Callback contains potentially dangerous code patterns" });
      process.exit(1);
      return;
    }

    const fn = new Function("return " + msg.callback)() as unknown;
    if (typeof fn !== "function") {
      postToMain({ type: "ERROR", error: "Invalid callback: reconstructed value is not a function" });
      process.exit(1);
      return;
    }
    callback = fn as ActorCallback;
  } else {
    postToMain({ type: "ERROR", error: "Worker INIT requires either callback or file" });
    process.exit(1);
    return;
  }

  postToMain({ type: "READY" });

  // Flush messages queued before INIT completed (child.receive or async file import race)
  const queued = preInitQueue;
  preInitQueue = [];
  for (const item of queued) await deliverToCallback(item.data, item.ackId);
}

async function handleSpawn(msg: WorkerSpawnPayload): Promise<void> {
  if (!callback) {
    preInitQueue.push({ data: msg.data });
    return;
  }
  const result = await safeTry(() => callback!(cachedSelf!, msg.data as Message, cachedCtx!));
  if (result.isErr) postToMain({ type: "ERROR", error: result.error });
}

function handleTerminate(): void {
  isCancelled = true;
  rejectAllPending("Actor terminated by main thread");
  for (const [, sp] of ownedTasks) sp.abort();
  ownedTasks.clear();
  process.exit(0);
}

function handleWriteGranted(msg: WriteGrantedMessage): void {
  if (pendingWrite) { pendingWrite.resolve(msg.lock); pendingWrite = null; }
}

async function handleInbox(msg: InboxMessage): Promise<void> {
  if (!callback) return;
  const message: Message = { msg: msg.msg, type: msg.fmt, handle: msg.handle, from: msg.from };
  const result = await safeTry(() => callback!(cachedSelf!, message, cachedCtx!));
  if (result.isErr) postToMain({ type: "ERROR", error: result.error });
}

type QueuedWorkerMsg = { readonly data: unknown; readonly ackId?: string };

/** Messages received before INIT completed — buffered, flushed after callback set. */
let preInitQueue: QueuedWorkerMsg[] = [];

/** Deliver a generic message to the callback. Queued until INIT completes. */
function handleIncomingMsg(data: unknown, ackId?: string): void {
  if (callback) void deliverToCallback(data, ackId);
  else preInitQueue.push({ data, ackId });
}

function deliverToCallback(data: unknown, ackId?: string): void {
  if (!callback) return;
  try {
    const ret = callback(cachedSelf!, data as Message, cachedCtx!);
    if (ret instanceof Promise) {
      void ret.then(
        () => {
          if (ackId) postToMain({ type: "MSG_DONE", ackId });
        },
        (err) => {
          const message = err instanceof Error ? err.message : String(err);
          postToMain({ type: "ERROR", error: formatIsolatedRuntimeError(message) });
          if (ackId) postToMain({ type: "MSG_DONE", ackId });
        },
      );
      return;
    }
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    postToMain({ type: "ERROR", error: formatIsolatedRuntimeError(message) });
  }
  if (ackId) postToMain({ type: "MSG_DONE", ackId });
}

function handleResourceResponse(id: string, result: unknown): void {
  const pending = pendingResourceRequests.get(id);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pending.resolve(result);
  pendingResourceRequests.delete(id);
}

function handleResourceError(id: string, error: string): void {
  const pending = pendingResourceRequests.get(id);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pending.reject(error);
  pendingResourceRequests.delete(id);
}

function handleChildSpawned(msg: ChildSpawnedMessage): void {
  const pending = pendingChildSpawns.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pending.resolve({ id: msg.childId, address: msg.address });
  pendingChildSpawns.delete(msg.requestId);
}

function handleSendResult(msg: SendResultMessage): void {
  const pending = pendingSends.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  if (msg.error === undefined) pending.resolve();
  else pending.reject(msg.error);
  pendingSends.delete(msg.requestId);
}

function handleStateResult(msg: StateResultMessage): void {
  const pending = pendingStateOps.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pendingStateOps.delete(msg.requestId);
  if (msg.error) pending.resolve(actorFail(msg.error.category, msg.error.message));
  else pending.resolve(Ok({ value: msg.value, keys: msg.keys }) as FutureResult<{ value?: unknown; keys?: readonly string[] }>);
}

function handleCapabilityResult(msg: CapabilityResultMessage): void {
  const pending = pendingCapabilityOps.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pendingCapabilityOps.delete(msg.requestId);
  if (msg.error) pending.resolve(actorFail<Capability | undefined>(msg.error.category, msg.error.message));
  else pending.resolve(Ok(msg.capability) as FutureResult<Capability | undefined>);
}

function handleRequestResult(msg: RequestResultMessage): void {
  const pending = pendingRequests.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pendingRequests.delete(msg.requestId);

  if (msg.error) {
    pending.resolve(actorFail<Message>(msg.error.category, msg.error.message));
    return;
  }
  if (!msg.reply) {
    pending.resolve(actorFail<Message>("DELIVERY_FAILED", "Internal response missing reply payload"));
    return;
  }
  pending.resolve(Ok({ msg: msg.reply.msg, data: msg.reply.data, from: msg.reply.from }) as FutureResult<Message>);
}

function handleChildSpawnError(msg: ChildSpawnErrorMessage): void {
  const pending = pendingChildSpawns.get(msg.requestId);
  if (!pending) return;
  if (pending.timer) clearTimeout(pending.timer);
  pending.reject(msg.error);
  pendingChildSpawns.delete(msg.requestId);
}

// --- Dispatch ---

const incomingHandlers: Record<string, (msg: IncomingMessage) => void | Promise<void>> = {
  INIT: (msg) => handleInit(msg as WorkerInitPayload),
  SPAWN: (msg) => handleSpawn(msg as WorkerSpawnPayload),
  TERMINATE: () => handleTerminate(),
  WRITE_GRANTED: (msg) => handleWriteGranted(msg as WriteGrantedMessage),
  INBOX: (msg) => handleInbox(msg as InboxMessage),
  RESOURCE_RESPONSE: (msg) => {
    const m = msg as { readonly id: string; readonly result: unknown };
    handleResourceResponse(m.id, m.result);
  },
  RESOURCE_ERROR: (msg) => {
    const m = msg as { readonly id: string; readonly error: string };
    handleResourceError(m.id, m.error);
  },
  CHILD_SPAWNED: (msg) => handleChildSpawned(msg as ChildSpawnedMessage),
  CHILD_SPAWN_ERROR: (msg) => handleChildSpawnError(msg as ChildSpawnErrorMessage),
  SEND_RESULT: (msg) => handleSendResult(msg as SendResultMessage),
  REQUEST_RESULT: (msg) => handleRequestResult(msg as RequestResultMessage),
  CAPABILITY_RESULT: (msg) => handleCapabilityResult(msg as CapabilityResultMessage),
  STATE_RESULT: (msg) => handleStateResult(msg as StateResultMessage),
  MSG: (msg) => {
    const m = msg as { readonly data: unknown; readonly ackId?: string };
    handleIncomingMsg(m.data, m.ackId);
  },
};

function handleMessage(raw: unknown): void {
  const msg = raw as IncomingMessage;
  const handler = incomingHandlers[msg.type];
  if (handler) {
    const result = handler(msg);
    if (result instanceof Promise) result.catch(() => {});
  }
}

port.on("message", handleMessage);
