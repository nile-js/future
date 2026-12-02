import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { actorErr, actorOk } from "./errors";
import { isFileSource } from "./wasm";
import type { FutureResult, MainToVmMessage, Vm, VmMessage, VmSource, VmToMainMessage } from "./types";

/**
 * createVm — isolated OS subprocess for untrusted code.
 *
 * Uses the same handle verbs as `ActorRef` and `createWasm`:
 * `receive(msg, data?)` delivers into the VM, `subscribe(fn)` listens to
 * messages sent out by the VM, and `stop()` kills the subprocess.
 *
 * Accepts an inline callback (default) or `{ file: "./handler.ts" }`.
 */
export function createVm(source: VmSource): Vm {
  const resolvedFile = isFileSource(source) ? resolve(source.file) : undefined;
  if (resolvedFile && !existsSync(resolvedFile)) {
    throw new Error(`VM source file not found: ${resolvedFile}`);
  }

  const vmId = generateId("vm");
  const bootstrapExtension = import.meta.url.endsWith(".ts") ? "ts" : "js";
  const vmBootstrapPath = new URL(`./vm-bootstrap.${bootstrapExtension}`, import.meta.url).pathname;

  let closed = false;
  const subscribers = new Set<(msg: VmMessage) => void>();

  const child = Bun.spawn({
    cmd: ["bun", vmBootstrapPath],
    ipc: (message) => handleVmMessage(message),
    serialization: "json",
    onExit: (code, signal) => {
      if (!closed) {
        console.error(
          `[vm ${vmId}] subprocess exited unexpectedly (code=${code ?? "null"}, signal=${signal ?? "null"}); vm stopped`,
        );
        closed = true;
        subscribers.clear();
      }
    },
  });

  function handleVmMessage(raw: unknown): void {
    const msg = raw as VmToMainMessage;
    switch (msg.type) {
      case "SEND": {
        if (closed) return;
        const message: VmMessage = { msg: msg.msg, data: msg.data, from: vmId };
        for (const fn of subscribers) fn(message);
        break;
      }
      case "ERROR": {
        if (!closed) {
          console.error(`[vm ${vmId}] error: ${msg.error}`);
          void stop();
        }
        break;
      }
      case "CLOSED": {
        if (!closed) {
          closed = true;
          subscribers.clear();
        }
        break;
      }
    }
  }

  function receive(msg: string, data?: unknown): FutureResult<void> {
    if (closed) {
      return actorErr("ISOLATE_CLOSED", `VM ${vmId} is stopped`);
    }
    const envelope: VmMessage = { msg, ...(data !== undefined ? { data } : {}), from: "host" };
    child.send({ type: "MSG", msg: envelope } satisfies MainToVmMessage);
    return actorOk();
  }

  function subscribe(fn: (msg: VmMessage) => void): () => void {
    if (closed) return () => {};
    subscribers.add(fn);
    return () => subscribers.delete(fn);
  }

  async function stop(): Promise<void> {
    if (closed) return;
    closed = true;
    subscribers.clear();
    child.send({ type: "CLOSE" } satisfies MainToVmMessage);
    child.kill();
  }

  const initMsg: MainToVmMessage = resolvedFile
    ? { type: "INIT", vmId, file: resolvedFile }
    : { type: "INIT", vmId, callback: (source as Exclude<VmSource, { file: string }>).toString() };
  child.send(initMsg);

  return Object.freeze({ id: vmId, receive, subscribe, stop });
}

let idCounter = 0;
function generateId(prefix: string): string {
  return `${prefix}-${Date.now()}-${++idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}
