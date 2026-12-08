/**
 * SQLite-backed durable key-value store (Bun `bun:sqlite` or Node.js 22.5+ `node:sqlite`).
 * Values are JSON; durability is opt-in because the store is only used when
 * passed to a supervisor as `store`.
 * @module store
 */

import { createRequire } from "node:module";
import type { Store } from "./types";

type SqlStatement = {
  readonly get: (...params: unknown[]) => unknown;
  readonly run: (...params: unknown[]) => unknown;
  readonly all: (...params: unknown[]) => unknown[];
};

type SqlDatabase = {
  readonly exec: (sql: string) => void;
  readonly prepare: (sql: string) => SqlStatement;
  readonly close: () => void;
};

type BunSqliteModule = {
  readonly Database: new (path: string, options?: { readonly create?: boolean }) => SqlDatabase;
};

type NodeSqliteModule = {
  readonly DatabaseSync: new (path: string) => SqlDatabase;
};

function openSqliteDatabase(path: string): SqlDatabase {
  const require = createRequire(import.meta.url);
  const isBun = typeof (globalThis as { readonly Bun?: unknown }).Bun !== "undefined";

  if (isBun) {
    const mod = require("bun:sqlite") as BunSqliteModule;
    return new mod.Database(path, { create: true });
  }

  try {
    const mod = require("node:sqlite") as NodeSqliteModule;
    return new mod.DatabaseSync(path);
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(
      `createStore requires Bun 1.4.5+ or Node.js 22.5+ with built-in SQLite (${detail})`,
    );
  }
}

/**
 * Opt-in durable key-value store backed by built-in SQLite (`bun:sqlite` on Bun,
 * `node:sqlite` on Node.js 22.5+). Pass it to a supervisor as `store` to enable
 * `ctx.state`; the store stays user-owned (never auto-closed).
 *
 * @example
 * const store = createStore("./future.db");
 * const supervisor = createSupervisor({ node: "a", store });
 */
export function createStore(pathOrOptions: string | { readonly path: string }): Store {
  const path = typeof pathOrOptions === "string" ? pathOrOptions : pathOrOptions?.path;
  if (typeof path !== "string" || path.length === 0) {
    throw new Error("createStore: path is required");
  }

  const db = openSqliteDatabase(path);
  db.exec("PRAGMA journal_mode = WAL");
  db.exec(`
    CREATE TABLE IF NOT EXISTS future_kv (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    )
  `);

  const readStmt = db.prepare("SELECT value FROM future_kv WHERE key = ?");
  const writeStmt = db.prepare(
    `INSERT INTO future_kv (key, value, updated_at) VALUES (?, ?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
  );
  const deleteStmt = db.prepare("DELETE FROM future_kv WHERE key = ?");
  const keysStmt = db.prepare(
    "SELECT key FROM future_kv WHERE substr(key, 1, ?) = ? ORDER BY key",
  );
  const changesStmt = db.prepare("SELECT changes() AS changes");

  type ValueRow = { readonly value: string };
  type KeyRow = { readonly key: string };
  type ChangesRow = { readonly changes: number };

  return {
    get: <T = unknown>(key: string): T | undefined => {
      const row = readStmt.get(key) as ValueRow | undefined;
      return row ? (JSON.parse(row.value) as T) : undefined;
    },
    set: (key, value) => {
      const json = JSON.stringify(value);
      if (json === undefined) throw new Error("Store: value is not JSON-serializable");
      writeStmt.run(key, json, Date.now());
    },
    delete: (key) => {
      deleteStmt.run(key);
      const row = changesStmt.get() as ChangesRow | undefined;
      return (row?.changes ?? 0) > 0;
    },
    keys: (prefix = "") => (keysStmt.all(prefix.length, prefix) as KeyRow[]).map((row) => row.key),
    close: () => db.close(),
  };
}
