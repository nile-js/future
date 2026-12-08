import { Ok, safeTry } from "slang-ts";
import { actorFail } from "./errors";
import type {
  ActorAddress,
  ActorDiagnostics,
  ActorEventMap,
  ActorEventName,
  ActorId,
  ActorRef,
  ChainableReader,
  FutureResult,
  Lock,
  Message,
  PoolStats,
  SendPolicy,
} from "./types";

/**
 * Scoped Tier 2 read helper shared by `ActorRef.use`, `ActorGroup.use`, and `ctx.use`.
 * Always releases `msg.handle` after reading, even if `fn` throws.
 */
export function useSharedBox<R>(params: {
  readonly msg: Message;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
  readonly fn: (reader: ChainableReader) => R;
}): FutureResult<R> {
  const { msg, read, release, fn } = params;
  const reader = read(msg);
  if (!reader || !msg.handle) {
    return actorFail<R>("INVALID_INPUT", "Message does not carry an active shared-memory handle");
  }
  const handle = msg.handle;
  const outcome = safeTry((): { readonly value: R } => ({ value: fn(reader) }));
  if (outcome instanceof Promise) {
    release(handle);
    return actorFail<R>("INVALID_INPUT", "use() expects a synchronous reader callback; read the data inside use() and run async work after");
  }
  release(handle);
  if (outcome.isErr) {
    return actorFail<R>("INVALID_INPUT", outcome.error);
  }
  return Ok(outcome.value.value as unknown) as FutureResult<R>;
}

/**
 * Factory for `ActorRef` — main-thread handle to a running actor.
 * Mirrors `Vm` and `Wasm` handle verbs (`receive`, `on`, `stop`).
 */
export function createActorRef(options: {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly deliverMessage: (msg: string, data?: unknown) => FutureResult<void>;
  readonly deliverMessageWithPolicy: (msg: string, data: unknown, policy: SendPolicy) => Promise<FutureResult<void>>;
  readonly subscribeEvent: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void) => () => void;
  readonly getStats?: () => PoolStats;
  readonly stopActor: () => void | Promise<void>;
  readonly readFromBox: (msg: Message) => ChainableReader | null;
  readonly releaseBox: (handle: Lock) => void;
  readonly getDiagnostics: () => FutureResult<ActorDiagnostics>;
  readonly linkTo: (other: ActorRef | ActorAddress) => void;
  readonly monitor: (other: ActorRef | ActorAddress) => void;
}): ActorRef {
  const {
    id,
    address,
    deliverMessage,
    deliverMessageWithPolicy,
    subscribeEvent,
    getStats,
    stopActor,
    readFromBox,
    releaseBox,
    getDiagnostics,
    linkTo,
    monitor,
  } = options;

  function receive(msg: string, data?: unknown): FutureResult<void>;
  function receive(msg: string, data: unknown, policy: SendPolicy): Promise<FutureResult<void>>;
  function receive(msg: string, data?: unknown, policy?: SendPolicy): FutureResult<void> | Promise<FutureResult<void>> {
    if (policy !== undefined) {
      return deliverMessageWithPolicy(msg, data, policy);
    }
    return deliverMessage(msg, data);
  }

  const on = <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void): (() => void) => {
    return subscribeEvent(event, fn);
  };

  const read = (msg: Message): ChainableReader | null => {
    return readFromBox(msg);
  };

  const release = (handle: Lock): void => {
    releaseBox(handle);
  };

  const use = <R>(msg: Message, fn: (reader: ChainableReader) => R): FutureResult<R> =>
    useSharedBox({ msg, read: readFromBox, release: releaseBox, fn });

  const link = (other: ActorRef | ActorAddress): void => {
    linkTo(other);
  };

  const monitorActor = (other: ActorRef | ActorAddress): void => {
    monitor(other);
  };

  const stats = (): PoolStats =>
    getStats ? getStats() : { size: 1, busy: 0, idle: 1, queued: 0, completed: 0, replaced: 0 };

  const stop = (): Promise<void> => Promise.resolve(stopActor());

  return Object.freeze({
    id,
    address,
    receive,
    on,
    stats,
    stop,
    read,
    release,
    use,
    getDiagnostics,
    link,
    monitor: monitorActor,
  });
}
