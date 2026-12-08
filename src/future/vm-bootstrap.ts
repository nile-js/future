/**
 * VM subprocess entry point. Receives INIT (callback string or file) ->
 * runs handler for each incoming MSG -> forwards self.send() to main.
 * @module vm-bootstrap
 */

import { pathToFileURL } from "node:url";
import { safeTry } from "slang-ts";
import { actorErr, actorOk } from "./errors";
import { match } from "./match-msg";
import { formatIsolatedRuntimeError, hasDangerousCallbackPattern } from "./source-utils";
import type { MainToVmMessage, VmCallback, VmContext, VmMessage, VmSelf } from "./types";

Object.assign(globalThis, { match });

type QueuedVmMsg = { readonly msg: VmMessage; readonly ackId?: string };

let vmId = "";
let callback: VmCallback | undefined;
let cachedSelf: VmSelf | undefined;
let cachedCtx: VmContext | undefined;
let isCancelled = false;
let preInitQueue: QueuedVmMsg[] = [];

function postToMain(msg: unknown): void {
  process.send?.(msg);
}

function createVmSelf(): VmSelf {
  return {
    id: vmId,
    send: (msg, data) => {
      if (isCancelled) return actorErr("ISOLATE_CLOSED", `VM ${vmId} is stopped`);
      postToMain({ type: "SEND", msg, data });
      return actorOk();
    },
    receive: (msg, data) => {
      if (isCancelled) return actorErr("ISOLATE_CLOSED", `VM ${vmId} is stopped`);
      const selfMsg: VmMessage = { msg, ...(data !== undefined ? { data } : {}), from: vmId };
      queueMicrotask(() => {
        if (!isCancelled) void handleMsg(selfMsg);
      });
      return actorOk();
    },
  };
}

function createVmContext(): VmContext {
  return {
    get isCancelled() { return isCancelled; },
    stop: () => {
      isCancelled = true;
      postToMain({ type: "CLOSED" });
      process.exit(0);
    },
    match,
  };
}

async function handleInit(msg: { vmId: string; callback?: string; file?: string }): Promise<void> {
  vmId = msg.vmId;
  cachedSelf = createVmSelf();
  cachedCtx = createVmContext();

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
    callback = loaded.value as VmCallback;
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
    callback = fn as VmCallback;
  } else {
    postToMain({ type: "ERROR", error: "VM INIT requires either callback or file" });
    process.exit(1);
    return;
  }

  postToMain({ type: "READY" });

  const queued = preInitQueue;
  preInitQueue = [];
  for (const item of queued) {
    await handleMsg(item.msg, item.ackId);
  }
}

async function handleMsg(raw: VmMessage, ackId?: string): Promise<void> {
  if (isCancelled) return;
  if (!callback) {
    preInitQueue.push({ msg: raw, ackId });
    return;
  }
  try {
    const result = await safeTry(() => callback!(cachedSelf!, raw, cachedCtx!));
    if (result.isErr) postToMain({ type: "ERROR", error: formatIsolatedRuntimeError(result.error) });
  } finally {
    if (ackId) postToMain({ type: "MSG_DONE", ackId });
  }
}

function handleClose(): void {
  isCancelled = true;
  postToMain({ type: "CLOSED" });
  process.exit(0);
}

process.on("message", (raw: unknown) => {
  const msg = raw as MainToVmMessage;
  switch (msg.type) {
    case "INIT": void handleInit(msg); break;
    case "MSG": void handleMsg(msg.msg, msg.ackId); break;
    case "CLOSE": handleClose(); break;
  }
});
