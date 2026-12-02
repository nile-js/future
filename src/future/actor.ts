import { Ok, safeTry } from "slang-ts";
import { actorFail } from "./errors";
import type {
  ActorAddress,
  ActorDiagnostics,
  ActorId,
  ActorRef,
  ChainableReader,
  FutureResult,
  Lock,
  Message,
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
 * Mirrors `Vm` and `Wasm` handle verbs (`receive`, `subscribe`, `stop`).
 */
export function createActorRef(options: {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly deliverMessage: (msg: string, data?: unknown) => FutureResult<void>;
  readonly subscribeToMessages: (fn: (msg: Message) => void) => () => void;
  readonly stopActor: () => void;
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
    subscribeToMessages,
    stopActor,
    readFromBox,
    releaseBox,
    getDiagnostics,
    linkTo,
    monitor,
  } = options;

  const receive = (msg: string, data?: unknown): FutureResult<void> => {
    return deliverMessage(msg, data);
  };

  const subscribe = (fn: (msg: Message) => void): (() => void) => {
    return subscribeToMessages(fn);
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

  return Object.freeze({
    id,
    address,
    receive,
    subscribe,
    stop: stopActor,
    read,
    release,
    use,
    getDiagnostics,
    link,
    monitor: monitorActor,
  });
}
