/**
 * VM subprocess entry point. Receives INIT (callback string) → reconstructs
 * the callback → runs it for each incoming MSG → forwards self.emit() to main.
 * Deliberately minimal: no actors, no Tier 2, no supervision.
 * @module vm-bootstrap
 */

import { pathToFileURL } from "node:url";
import { safeTry } from "slang-ts";
import type { MainToVmMessage, VmCallback, VmContext, VmSelf } from "./types";
import { match } from "./match-msg";

// Serialized vm callbacks have no outer scope: bare `match` global passes
// callback validation (`globalThis` literal does not).
Object.assign(globalThis, { match });

// --- Mutable state (single execution context) ---

let vmId = "";
let callback: VmCallback | undefined;
let isCancelled = false;
let preInitQueue: unknown[] = [];

// --- Port helper (Node-style IPC: process.send / process.on("message")) ---

function postToMain(msg: unknown): void {
  process.send?.(msg);
}

// --- VmSelf — mirrors ActorSelf ergonomics ---

function createVmSelf(): VmSelf {
  return {
    id: vmId,
    emit: (msg, data) => postToMain({ type: "SEND", msg, data }),
  };
}

// --- VmContext — minimal by design ---

function createVmContext(): VmContext {
  return {
    get isCancelled() { return isCancelled; },
    terminate: () => {
      isCancelled = true;
      postToMain({ type: "CLOSED" });
      process.exit(0);
    },
    match,
  };
}

// --- Message handling ---

const dangerous = [/\brequire\s*\(/, /\bprocess\b/, /\bglobalThis\b/, /\bimport\s*\(/, /\beval\s*\(/, /\bFunction\s*\(/];

async function handleInit(msg: { vmId: string; callback?: string; file?: string }): Promise<void> {
  vmId = msg.vmId;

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
    if (dangerous.some((p) => p.test(msg.callback!))) {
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
    await handleMsg(item);
  }
}

async function handleMsg(raw: unknown): Promise<void> {
  if (isCancelled) return;
  if (!callback) {
    preInitQueue.push(raw);
    return;
  }
  const self = createVmSelf();
  const ctx = createVmContext();
  const result = await safeTry(() => callback!(self, raw, ctx));
  if (result.isErr) postToMain({ type: "ERROR", error: result.error });
}

function handleClose(): void {
  isCancelled = true;
  postToMain({ type: "CLOSED" });
  process.exit(0);
}

// --- Dispatch ---

process.on("message", (raw: unknown) => {
  const msg = raw as MainToVmMessage;
  switch (msg.type) {
    case "INIT": void handleInit(msg); break;
    case "MSG": void handleMsg(msg.msg); break;
    case "CLOSE": handleClose(); break;
  }
});
