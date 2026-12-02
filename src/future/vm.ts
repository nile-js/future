import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { isFileSource } from "./wasm";
import type { MainToVmMessage, Vm, VmMessage, VmSource, VmToMainMessage } from "./types";

/**
 * createVm — isolated OS subprocess for UNTRUSTED code.
 *
 * ⚠️ HEAVY. Do not use by default. This spawns a real subprocess:
 *   • ~50-100ms one-time spawn cost
 *   • its own process memory footprint (separate heap, own RSS)
 *   • data serialized over IPC both ways (NO zero-copy across the boundary)
 *   • a whole separate process to manage, monitor, and clean up
 *
 * Use ONLY when you need hard isolation that threads cannot give:
 *   • untrusted/plugin code — a native crash must not kill your process
 *   • multi-tenant bounding — per-tenant OS-level memory limits
 *   • risky native addons (sharp, canvas, node-gyp) with segfault potential
 *
 * For everything else, prefer createSupervisor — it gives logical
 * per-actor isolation at thread cost.
 *
 * The VM is deliberately simple: NO actors, NO spawn, NO groups, NO links,
 * NO supervision, NO Tier 2, NO memory pool. One actor body, one subprocess,
 * send + receive. Limited by design to prevent overuse.
 *
 * Accepts an inline callback (default) or `{ file: "./handler.ts" }` exporting
 * a default handler function.
 *
 * @example
 * const vm = createVm(async (self, msg, ctx) => {
 *   ctx.match(msg, {
 *     transform: (m) => self.emit("result", { data: untrustedTransform(m.data) }),
 *     _: (m) => self.emit("error", { reason: `unknown message: ${m.msg}` }),
 *   });
 * });
 * vm.send({ msg: "transform", data: "..." });
 * vm.receive((m) => match(m, { result: (m) => println(m.data) }));
 * await vm.close();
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
          `[vm ${vmId}] subprocess exited unexpectedly (code=${code ?? "null"}, signal=${signal ?? "null"}); vm closed`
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
          void close();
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

  function send(msg: unknown): void {
    if (closed) return;
    child.send({ type: "MSG", msg } satisfies MainToVmMessage);
  }

  function receive(fn: (msg: VmMessage) => void): () => void {
    subscribers.add(fn);
    return () => subscribers.delete(fn);
  }

  async function close(): Promise<void> {
    if (closed) return;
    closed = true;
    subscribers.clear();
    child.send({ type: "CLOSE" } satisfies MainToVmMessage);
    child.kill();
  }

  // Send INIT once the IPC channel is open
  const initMsg: MainToVmMessage = resolvedFile
    ? { type: "INIT", vmId, file: resolvedFile }
    : { type: "INIT", vmId, callback: (source as Exclude<VmSource, { file: string }>).toString() };
  child.send(initMsg);

  return Object.freeze({ id: vmId, send, receive, close });
}

// --- ID generation (mirrors supervisor) ---

let idCounter = 0;
function generateId(prefix: string): string {
  return `${prefix}-${Date.now()}-${++idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}
