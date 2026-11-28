/**
 * Bounded JSON data cache for distributed references (Phase 8).
 * Values are serialized JSON, so refs work across cluster transports without
 * pretending Tier 2/shared memory crosses the wire.
 * @module data-cache
 */

export type CacheError = { readonly ok: false; readonly error: string };
export type CachePutResult = { readonly ok: true } | CacheError;
export type CacheGetResult =
  | { readonly found: true; readonly value: unknown }
  | { readonly found: false };

/**
 * Bounded JSON cache used by data refs (Phase 8). Values are serialized so a
 * ref can be resolved on another node without sharing memory.
 */
export type DataCache = {
  readonly put: (key: string, value: unknown, ttlMs?: number) => CachePutResult;
  readonly get: (key: string) => CacheGetResult;
  readonly delete: (key: string) => boolean;
  readonly size: () => number;
};

export function createDataCache(options: {
  readonly maxEntries?: number;
  readonly ttlMs?: number;
  readonly maxBytes?: number;
}): DataCache {
  const maxEntries = options.maxEntries ?? 1000;
  const defaultTtlMs = options.ttlMs ?? 300_000;
  const maxBytes = options.maxBytes ?? 1_048_576;
  const entries = new Map<string, { readonly json: string; readonly expiresAt: number }>();

  function prune(now: number): void {
    for (const [key, entry] of entries) {
      if (entry.expiresAt <= now) entries.delete(key);
    }
  }

  return {
    put: (key, value, ttlMs) => {
      const now = Date.now();
      prune(now);

      let json: string | undefined;
      try {
        json = JSON.stringify(value);
      } catch {
        return { ok: false, error: "value is not JSON-serializable" };
      }
      if (json === undefined) return { ok: false, error: "value is not JSON-serializable" };

      const bytes = Buffer.byteLength(json);
      if (bytes > maxBytes) return { ok: false, error: `value exceeds ${maxBytes} bytes` };

      if (!entries.has(key) && entries.size >= maxEntries) {
        const oldest = entries.keys().next().value;
        if (oldest !== undefined) entries.delete(oldest);
      }
      const ttl = Math.max(1, ttlMs ?? defaultTtlMs);
      entries.set(key, { json, expiresAt: now + ttl });
      return { ok: true };
    },

    get: (key) => {
      prune(Date.now());
      const entry = entries.get(key);
      if (!entry) return { found: false };
      return { found: true, value: JSON.parse(entry.json) };
    },

    delete: (key) => entries.delete(key),
    size: () => entries.size,
  };
}
