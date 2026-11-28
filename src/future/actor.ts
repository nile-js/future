import type { Result } from "slang-ts";
import type {
  ActorAddress,
  ActorId,
  ActorDiagnostics,
  ActorRef,
  Lock,
  MainToWorkerMessage,
  Message,
  ChainableReader,
} from "./types";

/**
 * Factory for ActorRef — user-facing handle to a spawned actor.
 * Delegates all operations to supervisor internals via injected callbacks.
 */
export function createActorRef(options: {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly sendToWorker: (msg: MainToWorkerMessage) => void;
  readonly subscribeToMessages: (fn: (msg: Message) => void) => () => void;
  readonly terminate: () => void;
  readonly readFromBox: (msg: Message) => ChainableReader | null;
  readonly releaseBox: (handle: Lock) => void;
  readonly getDiagnostics: () => Result<ActorDiagnostics, string>;
  readonly linkTo: (other: ActorRef | ActorAddress) => void;
  readonly monitor: (other: ActorRef | ActorAddress) => void;
}): ActorRef {
  const {
    id,
    address,
    sendToWorker,
    subscribeToMessages,
    terminate,
    readFromBox,
    releaseBox,
    getDiagnostics,
    linkTo,
    monitor,
  } = options;

  const receive = (msg: unknown): void => {
    sendToWorker({ type: "SPAWN", data: msg });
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
    terminate,
    read,
    release,
    getDiagnostics,
    link,
    monitor: monitorActor,
  });
}
