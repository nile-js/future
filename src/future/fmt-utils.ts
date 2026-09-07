/**
 * Shared buffer/format utilities for actor contexts (ctx.fmt).
 * Moved out of worker-bootstrap so main-thread (local-mode) contexts share
 * the exact same encode/decode/alloc semantics — no duplicated behavior.
 * @module fmt-utils
 */

import type { FormatUtils } from "./types";

function safeParseJson(str: string): { readonly ok: true; readonly value: unknown } | { readonly ok: false } {
  try { return { ok: true, value: JSON.parse(str) }; }
  catch { return { ok: false }; }
}

export function createFormatUtils(): FormatUtils {
  const encoder = new TextEncoder();
  const decoder = new TextDecoder();
  const encodeString = (str: string): Uint8Array => encoder.encode(str);
  const encodeJson = (obj: unknown): Uint8Array => encoder.encode(JSON.stringify(obj));

  const allocBase = (size: number): Uint8Array => new Uint8Array(size);
  const alloc = Object.assign(allocBase, {
    u8: (length: number) => new Uint8Array(length),
    i8: (length: number) => new Int8Array(length),
    u16: (length: number) => new Uint16Array(length),
    i16: (length: number) => new Int16Array(length),
    u32: (length: number) => new Uint32Array(length),
    i32: (length: number) => new Int32Array(length),
    u64: (length: number) => new BigUint64Array(length),
    i64: (length: number) => new BigInt64Array(length),
    f32: (length: number) => new Float32Array(length),
    f64: (length: number) => new Float64Array(length),
  });

  const coerce = (data: unknown): Uint8Array => {
    if (data instanceof Uint8Array) return data;
    if (typeof data === "string") return encodeString(data);
    return encodeJson(data);
  };

  return {
    alloc,
    from: coerce,
    encode: coerce,
    decode: (buffer) => {
      const str = decoder.decode(buffer);
      const parsed = safeParseJson(str);
      return parsed.ok ? parsed.value : str;
    },
    json: { encode: (obj) => encodeJson(obj), decode: (buf) => JSON.parse(decoder.decode(buf)) },
    string: { encode: (str) => encodeString(str), decode: (buf) => decoder.decode(buf) },
    cbor: {
      encode: () => { throw new Error("CBOR codec not configured"); },
      decode: () => { throw new Error("CBOR codec not configured"); },
    },
  };
}
