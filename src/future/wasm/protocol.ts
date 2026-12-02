/**
 * Framed NDJSON wire protocol between the host runtime and a WASM guest.
 *
 * Guest-to-host frames start with ASCII Record Separator (`\x1e`) so stray
 * `print()` / `console.log()` output never corrupts protocol parsing.
 * Both directions enforce a byte size cap to protect host memory.
 */

import { z } from "zod";
import { Err, Ok, safeTry } from "slang-ts";
import type { Result } from "slang-ts";
import type { MainToWasmMessage, WasmToMainMessage } from "../types";

/** Prefix distinguishing Future protocol frames from ordinary guest stdout. */
export const WASM_FRAME_PREFIX = "\u001e";

/** Default max bytes allowed for a single framed message (1 MiB, matches cluster policy). */
export const DEFAULT_WASM_MAX_FRAME_BYTES = 1_048_576;

const encoder = new TextEncoder();

const guestFrameSchema = z.discriminatedUnion("type", [
  z.object({ v: z.literal(1), type: z.literal("READY") }),
  z.object({ v: z.literal(1), type: z.literal("SEND"), msg: z.string(), data: z.unknown().optional() }),
  z.object({ v: z.literal(1), type: z.literal("ERROR"), error: z.string() }),
  z.object({ v: z.literal(1), type: z.literal("CLOSED") }),
]);

/** Parsed result of a single stdout line emitted by a WASM guest. */
export type DecodedGuestLine =
  | { readonly kind: "ignore" }
  | { readonly kind: "frame"; readonly frame: WasmToMainMessage }
  | { readonly kind: "invalid"; readonly error: string };

/**
 * Serialize a host-to-guest frame as a newline-terminated JSON line.
 * Rejects unserializable values or payloads larger than `maxFrameBytes`.
 */
export function encodeHostFrame(params: {
  readonly message: MainToWasmMessage;
  readonly maxFrameBytes?: number;
}): Result<string, string> {
  const limit = params.maxFrameBytes ?? DEFAULT_WASM_MAX_FRAME_BYTES;
  const serialized = safeTry(() => JSON.stringify(params.message));
  if (serialized.isErr) {
    return Err(`Could not serialize message for WASM isolate: ${serialized.error}`);
  }
  const line = `${serialized.value}\n`;
  const byteLength = encoder.encode(line).byteLength;
  if (byteLength > limit) {
    return Err(`Message size (${byteLength} bytes) exceeds maxFrameBytes limit (${limit})`);
  }
  return Ok(line);
}

/**
 * Decode a single stdout line from a WASM guest.
 * Lines without the `\x1e` prefix are treated as user output and ignored.
 */
export function decodeGuestLine(params: {
  readonly line: string;
  readonly maxFrameBytes?: number;
}): DecodedGuestLine {
  const { line } = params;
  if (!line.startsWith(WASM_FRAME_PREFIX)) {
    return { kind: "ignore" };
  }

  const limit = params.maxFrameBytes ?? DEFAULT_WASM_MAX_FRAME_BYTES;
  const payload = line.slice(WASM_FRAME_PREFIX.length);
  const byteLength = encoder.encode(payload).byteLength;
  if (byteLength > limit) {
    return {
      kind: "invalid",
      error: `Guest frame size (${byteLength} bytes) exceeds maxFrameBytes limit (${limit})`,
    };
  }

  const parsed = safeTry((): Record<string, unknown> => {
    const value = JSON.parse(payload);
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      throw new Error("expected JSON object frame");
    }
    return value as Record<string, unknown>;
  });
  if (parsed.isErr) {
    return { kind: "invalid", error: `Malformed JSON frame from WASM guest: ${parsed.error}` };
  }

  const validated = guestFrameSchema.safeParse(parsed.value);
  if (!validated.success) {
    return {
      kind: "invalid",
      error: `Invalid WASM guest frame shape: ${validated.error.issues.map((i) => i.message).join(", ")}`,
    };
  }

  return { kind: "frame", frame: validated.data };
}
