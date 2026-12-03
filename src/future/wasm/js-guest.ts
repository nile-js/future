/**
 * Embedded JavaScript guest bootstrap executed inside the WASM JS sandbox.
 *
 * Exposes the same `self`, `ctx`, and bare `match` ergonomics as `vm-bootstrap.ts`.
 * Speaks Future's `\x1e`-prefixed NDJSON protocol over stdin/stdout so user
 * `console.log()` calls never corrupt host-guest framing.
 */

import { WASM_FRAME_PREFIX } from "./protocol";

/**
 * Build the `/workspace/_future_guest.mjs` script for a JS WASM isolate.
 * - `mode: "callback"`: reconstructs a serialized `(self, msg, ctx) => ...` function.
 * - `mode: "module"`: imports `/workspace/_future_user.mjs` and reads default/`entry` export.
 */
export function buildJsGuestBootstrap(params: {
  readonly mode: "callback" | "module";
  readonly callbackSource?: string;
  readonly entry?: string;
}): string {
  const prefixJson = JSON.stringify(WASM_FRAME_PREFIX);
  const modeJson = JSON.stringify(params.mode);
  const entryJson = JSON.stringify(params.entry ?? "default");
  const callbackJson = JSON.stringify(params.callbackSource ?? "");

  return `import readline from "node:readline";

const FRAME_PREFIX = ${prefixJson};
const MODE = ${modeJson};
const ENTRY = ${entryJson};
const CALLBACK_SOURCE = ${callbackJson};

function writeFrame(frame) {
  process.stdout.write(FRAME_PREFIX + JSON.stringify({ v: 1, ...frame }) + "\\n");
}

function match(msg, handlers) {
  if (!handlers || typeof handlers._ !== "function") {
    throw new Error("Non-exhaustive match: fallback '_' handler is required");
  }
  const tag = msg && typeof msg === "object" && "msg" in msg ? msg.msg : undefined;
  const arm = typeof tag === "string" && Object.prototype.hasOwnProperty.call(handlers, tag)
    ? handlers[tag]
    : handlers._;
  return arm(msg);
}

globalThis.match = match;

let wasmId = "";
let isCancelled = false;
let handler = null;
let queue = Promise.resolve();

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

function shutdown(exitCode) {
  if (isCancelled) return;
  isCancelled = true;
  rl.close();
  process.exit(exitCode);
}

function createSelf() {
  return {
    id: wasmId,
    send: (msg, data) => {
      if (isCancelled) return { type: "Err", error: "WASM isolate is stopped", category: "ISOLATE_CLOSED", isOk: false, isErr: true };
      writeFrame({ type: "SEND", msg: String(msg), ...(data !== undefined ? { data } : {}) });
      return { type: "Ok", value: undefined, isOk: true, isErr: false };
    },
    receive: (msg, data) => {
      if (isCancelled) return { type: "Err", error: "WASM isolate is stopped", category: "ISOLATE_CLOSED", isOk: false, isErr: true };
      const selfMsg = { msg: String(msg), ...(data !== undefined ? { data } : {}), from: wasmId };
      queue = queue.then(() => handler && !isCancelled ? handler(createSelf(), selfMsg, createCtx()) : undefined);
      return { type: "Ok", value: undefined, isOk: true, isErr: false };
    },
  };
}

function createCtx() {
  return {
    get isCancelled() { return isCancelled; },
    stop: () => {
      if (isCancelled) return;
      writeFrame({ type: "CLOSED" });
      shutdown(0);
    },
    match,
  };
}

async function loadHandler() {
  if (MODE === "callback") {
    const fn = new Function("return (" + CALLBACK_SOURCE + ")")();
    if (typeof fn !== "function") {
      throw new Error("Invalid callback: reconstructed value is not a function");
    }
    return fn;
  }

  const mod = await import("/workspace/_future_user.mjs");
  const candidate = ENTRY === "default" ? (mod.default ?? mod.onMessage ?? mod.actor) : mod[ENTRY];
  if (typeof candidate !== "function") {
    throw new Error("JS handler export '" + ENTRY + "' is not a function");
  }
  return candidate;
}

async function handleLine(rawLine) {
  if (isCancelled) return;
  const trimmed = rawLine.trim();
  if (!trimmed) return;

  const frame = JSON.parse(trimmed);
  if (frame.type === "INIT") {
    wasmId = String(frame.id ?? "");
    return;
  }
  if (frame.type === "CLOSE") {
    writeFrame({ type: "CLOSED" });
    shutdown(0);
    return;
  }
  if (frame.type === "MSG") {
    if (!handler || isCancelled) return;
    await handler(createSelf(), frame.msg, createCtx());
  }
}

async function boot() {
  try {
    handler = await loadHandler();
  } catch (err) {
    writeFrame({ type: "ERROR", error: err instanceof Error ? err.message : String(err) });
    shutdown(1);
    return;
  }

  rl.on("line", (line) => {
    if (isCancelled) return;
    queue = queue
      .then(() => handleLine(line))
      .catch((err) => {
        if (isCancelled) return;
        writeFrame({ type: "ERROR", error: err instanceof Error ? err.message : String(err) });
        shutdown(1);
      });
  });

  writeFrame({ type: "READY" });
}

boot();
`;
}
