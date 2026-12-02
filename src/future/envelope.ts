/**
 * Remote envelope — one validated JSON shape for every transport.
 * Signed with the cluster secret so the sender address and payload cannot be
 * tampered with; timestamp + replay cache bound reuse.
 * @module envelope
 */

import { createHmac, randomUUID, timingSafeEqual } from "node:crypto";
import { z } from "zod";
import { Ok } from "slang-ts";
import type { FutureErrorCategory, FutureResult, RemoteActorAddress, RemoteEnvelope } from "./types";
import { actorFail, toFutureError } from "./errors";

export const DEFAULT_MAX_MESSAGE_BYTES = 1_048_576;
export const MAX_CLOCK_SKEW_MS = 30_000;
export const DEFAULT_REQUEST_TIMEOUT_MS = 5_000;
export const MAX_REQUEST_TIMEOUT_MS = 60_000;
export const RECEIVER_REQUEST_TIMEOUT_MS = 30_000;

export function clampRequestTimeout(value: number | undefined, fallback: number): number {
  if (value === undefined || !Number.isFinite(value)) return fallback;
  return Math.min(MAX_REQUEST_TIMEOUT_MS, Math.max(1, Math.floor(value)));
}

const remoteAddressSchema = z
  .object({
    cluster: z.string().min(1),
    node: z.string().min(1),
    actor: z.string().min(1),
  })
  .strict();

export const remoteEnvelopeSchema = z
  .object({
    v: z.literal(1),
    kind: z.enum(["send", "request", "reply"]),
    id: z.string().min(1),
    ts: z.number().int().nonnegative(),
    from: remoteAddressSchema,
    to: remoteAddressSchema,
    msg: z.string().min(1),
    data: z.unknown().optional(),
    timeoutMs: z.number().int().min(1).max(MAX_REQUEST_TIMEOUT_MS).optional(),
    sig: z.string().min(1),
  })
  .strict();

export type UnsignedEnvelope = Omit<RemoteEnvelope, "sig">;

export function canonicalEnvelope(envelope: UnsignedEnvelope): string {
  return JSON.stringify({
    v: envelope.v,
    kind: envelope.kind,
    id: envelope.id,
    ts: envelope.ts,
    from: envelope.from,
    to: envelope.to,
    msg: envelope.msg,
    data: envelope.data,
    timeoutMs: envelope.timeoutMs,
  });
}

export function signEnvelope(secret: string, envelope: UnsignedEnvelope): string {
  return createHmac("sha256", secret).update(canonicalEnvelope(envelope)).digest("hex");
}

export function verifyEnvelopeSignature(secret: string, envelope: RemoteEnvelope): boolean {
  const expected = Buffer.from(signEnvelope(secret, envelope), "hex");
  let received: Buffer;
  try {
    received = Buffer.from(envelope.sig, "hex");
  } catch {
    return false;
  }
  return expected.length === received.length && timingSafeEqual(expected, received);
}

export function createRemoteEnvelope(params: {
  readonly secret: string;
  readonly from: RemoteActorAddress;
  readonly to: RemoteActorAddress;
  readonly msg: string;
  readonly data?: unknown;
  readonly kind?: "send" | "request";
  readonly timeoutMs?: number;
}): RemoteEnvelope {
  const unsigned: UnsignedEnvelope = {
    v: 1,
    kind: params.kind ?? "send",
    id: randomUUID(),
    ts: Date.now(),
    from: params.from,
    to: params.to,
    msg: params.msg,
    data: params.data,
    timeoutMs: params.timeoutMs,
  };
  return { ...unsigned, sig: signEnvelope(params.secret, unsigned) };
}

export function createReplyEnvelope(params: {
  readonly secret: string;
  readonly request: RemoteEnvelope;
  readonly from: RemoteActorAddress;
  readonly data?: unknown;
}): RemoteEnvelope {
  const unsigned: UnsignedEnvelope = {
    v: 1,
    kind: "reply",
    id: params.request.id,
    ts: Date.now(),
    from: params.from,
    to: params.request.from,
    msg: "reply",
    data: params.data,
  };
  return { ...unsigned, sig: signEnvelope(params.secret, unsigned) };
}

function sameRemoteAddress(a: RemoteActorAddress, b: RemoteActorAddress): boolean {
  return a.cluster === b.cluster && a.node === b.node && a.actor === b.actor;
}

export function validateReplyEnvelope(params: {
  readonly raw: unknown;
  readonly secret: string;
  readonly clusterName: string;
  readonly localNode: string;
  readonly request: RemoteEnvelope;
  readonly maxMessageBytes: number;
  readonly now?: number;
}): FutureResult<RemoteEnvelope> {
  const size = envelopeByteSize(params.raw);
  if (size === null) return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "Reply is not JSON-serializable");
  if (size > params.maxMessageBytes) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Reply exceeds ${params.maxMessageBytes} bytes`);
  }

  const parsed = remoteEnvelopeSchema.safeParse(params.raw);
  if (!parsed.success) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Invalid reply: ${parsed.error.issues[0]?.message ?? "schema"}`);
  }
  const reply = parsed.data as RemoteEnvelope;

  if (reply.kind !== "reply") {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "Expected a reply envelope");
  }
  if (reply.id !== params.request.id) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Reply id does not match the request");
  }
  if (!sameRemoteAddress(reply.from, params.request.to)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Reply sender is not the request target");
  }
  if (!sameRemoteAddress(reply.to, params.request.from)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Reply target is not the requester");
  }
  if (reply.to.node !== params.localNode || reply.from.cluster !== params.clusterName) {
    return actorFail<RemoteEnvelope>("CLUSTER_MISMATCH", `Reply is not for cluster ${params.clusterName}`);
  }

  const now = params.now ?? Date.now();
  if (Math.abs(now - reply.ts) > MAX_CLOCK_SKEW_MS) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Reply timestamp outside the accepted window");
  }
  if (!verifyEnvelopeSignature(params.secret, reply)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Could not verify the reply signature");
  }

  return Ok(reply) as FutureResult<RemoteEnvelope>;
}

export function envelopeByteSize(raw: unknown): number | null {
  try {
    return Buffer.byteLength(JSON.stringify(raw) ?? "");
  } catch {
    return null;
  }
}

export type ReplayCache = { readonly check: (id: string, ts: number) => boolean };

export function createReplayCache(options: { readonly windowMs: number; readonly max?: number }): ReplayCache {
  const seen = new Map<string, number>();
  const max = options.max ?? 10_000;

  return {
    check: (id, ts) => {
      if (seen.has(id)) return false;
      const now = Date.now();
      seen.set(id, ts);
      if (seen.size > max) {
        for (const [key, seenAt] of seen) {
          if (now - seenAt > options.windowMs || seen.size > max) seen.delete(key);
          if (seen.size <= max) break;
        }
      }
      return true;
    },
  };
}

export type RateLimiter = (key: string) => boolean;

export function createRateLimiter(options: { readonly perSecond: number; readonly burst: number }): RateLimiter {
  const buckets = new Map<string, { tokens: number; last: number }>();
  const { perSecond, burst } = options;

  return (key) => {
    const now = Date.now();
    let bucket = buckets.get(key);
    if (!bucket) {
      bucket = { tokens: burst, last: now };
      buckets.set(key, bucket);
    }
    const elapsed = (now - bucket.last) / 1000;
    bucket.tokens = Math.min(burst, bucket.tokens + elapsed * perSecond);
    bucket.last = now;
    if (bucket.tokens < 1) return false;
    bucket.tokens -= 1;
    return true;
  };
}

export function validateInboundEnvelope(params: {
  readonly raw: unknown;
  readonly secret: string;
  readonly clusterName: string;
  readonly localNode: string;
  readonly maxMessageBytes: number;
  readonly replay: ReplayCache;
  readonly allowActors?: readonly string[];
  readonly now?: number;
  readonly expectKind?: "send" | "request";
}): FutureResult<RemoteEnvelope> {
  const size = envelopeByteSize(params.raw);
  if (size === null) return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "Envelope is not JSON-serializable");
  if (size > params.maxMessageBytes) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Envelope exceeds ${params.maxMessageBytes} bytes`);
  }

  const parsed = remoteEnvelopeSchema.safeParse(params.raw);
  if (!parsed.success) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Invalid envelope: ${parsed.error.issues[0]?.message ?? "schema"}`);
  }
  const envelope = parsed.data as RemoteEnvelope;

  if (envelope.kind !== "send" && envelope.kind !== "request") {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Unexpected envelope kind: ${envelope.kind}`);
  }
  if (envelope.kind !== "request" && envelope.timeoutMs !== undefined) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", "timeoutMs is only valid on internal data fetches");
  }
  if (params.expectKind && envelope.kind !== params.expectKind) {
    return actorFail<RemoteEnvelope>("DELIVERY_FAILED", `Expected a ${params.expectKind} envelope`);
  }

  if (envelope.from.cluster !== params.clusterName || envelope.to.cluster !== params.clusterName) {
    return actorFail<RemoteEnvelope>("CLUSTER_MISMATCH", `Envelope is not for cluster ${params.clusterName}`);
  }
  if (envelope.to.node !== params.localNode) {
    return actorFail<RemoteEnvelope>("UNKNOWN_ADDRESS", `Envelope target node ${envelope.to.node} is not ${params.localNode}`);
  }

  const now = params.now ?? Date.now();
  if (Math.abs(now - envelope.ts) > MAX_CLOCK_SKEW_MS) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Envelope timestamp outside the accepted window");
  }
  if (!verifyEnvelopeSignature(params.secret, envelope)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Could not verify the message signature");
  }
  if (!params.replay.check(envelope.id, envelope.ts)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", "Envelope id already seen");
  }
  if (params.allowActors && !params.allowActors.includes(envelope.to.actor)) {
    return actorFail<RemoteEnvelope>("AUTH_FAILED", `Actor not allowed in cluster: ${envelope.to.actor}`);
  }

  return Ok(envelope) as FutureResult<RemoteEnvelope>;
}

export type InboundOutcome =
  | { readonly ok: true }
  | { readonly ok: false; readonly category: FutureErrorCategory; readonly message: string };

export function toInboundOutcome(result: FutureResult<RemoteEnvelope>): InboundOutcome {
  if (result.isOk) return { ok: true };
  const err = toFutureError(result);
  return { ok: false, category: err.category, message: err.message };
}

export type RequestOutcome =
  | { readonly ok: true; readonly reply: RemoteEnvelope }
  | { readonly ok: false; readonly category: FutureErrorCategory; readonly message: string };

export function toRequestOutcome(result: FutureResult<RemoteEnvelope>): RequestOutcome {
  if (result.isOk) return { ok: true, reply: result.value };
  const err = toFutureError(result);
  return { ok: false, category: err.category, message: err.message };
}
