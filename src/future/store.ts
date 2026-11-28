/**
 * SQLite-backed durable key-value store (Bun-only runtime, `bun:sqlite`).
 * Values are JSON; durability is opt-in because the store is only used when
 * passed to a supervisor as `store`.
 * @module store
 */

import { Database } from "bun:sqlite";
import type { Store } from "./types";

/**
 * Opt-in durable key-value store on `bun:sqlite`. Pass it to a supervisor as
 * `store` to enable `ctx.state`; the store stays user-owned (never auto-closed).
 *
 * @example
 * const store = createStore({ path: "./future.db" });
 * const supervisor = createSupervisor({ node: "a", store });
 */
export function createStore(options: { readonly path: string }): Store {
  if (typeof options.path !== "string" || options.path.length === 0) {
    throw new Error("createStore: path is required");
  }

  const db = new Database(options.path, { create: true });
  db.exec("PRAGMA journal_mode = WAL");
  db.exec(`
    CREATE TABLE IF NOT EXISTS future_kv (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);

  const readStmt = db.query<{ value: string }, [string]>("SELECT value FROM future_kv WHERE key = ?");
  const writeStmt = db.query<void, [string, string, number]>(
    `INSERT INTO future_kv (key, value, updated_at) VALUES (?, ?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
  );
  const deleteStmt = db.query<unknown, [string]>("DELETE FROM future_kv WHERE key = ?");
  const keysStmt = db.query<{ key: string }, [number, string]>(
    "SELECT key FROM future_kv WHERE substr(key, 1, ?) = ? ORDER BY key",
  );
  const changesStmt = db.query<{ changes: number }, []>("SELECT changes() AS changes");

  return {
    get: <T = unknown>(key: string): T | undefined => {
      const row = readStmt.get(key);
      return row ? (JSON.parse(row.value) as T) : undefined;
    },
    set: (key, value) => {
      const json = JSON.stringify(value);
      if (json === undefined) throw new Error("Store: value is not JSON-serializable");
      writeStmt.run(key, json, Date.now());
    },
    delete: (key) => {
      deleteStmt.run(key);
      return (changesStmt.get()?.changes ?? 0) > 0;
    },
    keys: (prefix = "") => keysStmt.all(prefix.length, prefix).map((row) => row.key),
    close: () => db.close(),
  };
}
