/**
 * Safe host-to-sandbox filesystem seeding and optional close-time sync.
 *
 * Guest code runs inside an isolated virtual MemFS and never holds direct OS
 * handles to host files. Host mounts copy files into the sandbox at boot
 * (copy-on-write by default); only mounts with `syncOnClose: true` write back.
 */

import { lstatSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, posix, resolve } from "node:path";
import type { WasmFileSystem, WasmFsMount } from "../types";

/** Normalized mount specification after resolving host and guest paths. */
export type ResolvedFsMount = {
  readonly guestPath: string;
  readonly hostPath: string;
  readonly isDirectory: boolean;
  readonly syncOnClose: boolean;
};

/**
 * Normalize and validate a guest filesystem path anchored inside `/workspace`.
 * Accepts `"data/in"`, `"/data/in"`, or `"/workspace/data/in"` and rejects `..` traversal.
 */
export function normalizeGuestPath(rawPath: string): string {
  const cleaned = rawPath.startsWith("/") ? rawPath : `/${rawPath}`;
  const segments = cleaned.split("/").filter(Boolean);
  if (segments.some((s) => s === "..")) {
    throw new Error(`Invalid sandbox filesystem path (traversal disallowed): ${rawPath}`);
  }
  if (segments[0] === "workspace") {
    return `/${segments.join("/")}`;
  }
  return segments.length === 0 ? "/workspace" : `/workspace/${segments.join("/")}`;
}

/** Resolve and validate host mount configs against the real filesystem. */
export function resolveFsMounts(mounts: Readonly<Record<string, WasmFsMount>>): readonly ResolvedFsMount[] {
  return Object.entries(mounts).map(([rawGuest, target]) => {
    const guestPath = normalizeGuestPath(rawGuest);
    const hostInput = typeof target === "string" ? target : target.path;
    const syncOnClose = typeof target === "string" ? false : target.syncOnClose === true;
    const hostPath = resolve(hostInput);
    const stats = lstatSync(hostPath);
    return {
      guestPath,
      hostPath,
      isDirectory: stats.isDirectory(),
      syncOnClose,
    };
  });
}

/** Recursively copy a host file or directory into the sandbox virtual FS. */
async function copyHostTreeToSandbox(params: {
  readonly fs: WasmFileSystem;
  readonly hostPath: string;
  readonly guestPath: string;
  readonly isDirectory: boolean;
}): Promise<void> {
  const { fs, hostPath, guestPath, isDirectory } = params;
  if (!isDirectory) {
    const parent = posix.dirname(guestPath);
    if (parent !== "/") await fs.mkdir(parent, { recursive: true });
    await fs.writeFile(guestPath, new Uint8Array(readFileSync(hostPath)));
    return;
  }

  await fs.mkdir(guestPath, { recursive: true });
  const entries = readdirSync(hostPath, { withFileTypes: true });
  for (const entry of entries) {
    const nextHost = join(hostPath, entry.name);
    const nextGuest = posix.join(guestPath, entry.name);
    if (entry.isDirectory()) {
      await copyHostTreeToSandbox({ fs, hostPath: nextHost, guestPath: nextGuest, isDirectory: true });
    } else if (entry.isFile()) {
      await fs.writeFile(nextGuest, new Uint8Array(readFileSync(nextHost)));
    }
  }
}

/** Seed all configured host mounts into the sandbox virtual FS before guest launch. */
export async function seedSandboxMounts(params: {
  readonly fs: WasmFileSystem;
  readonly mounts: readonly ResolvedFsMount[];
}): Promise<void> {
  for (const mount of params.mounts) {
    await copyHostTreeToSandbox({
      fs: params.fs,
      hostPath: mount.hostPath,
      guestPath: mount.guestPath,
      isDirectory: mount.isDirectory,
    });
  }
}

/** Recursively copy a sandbox virtual FS tree back to the host when `syncOnClose` is true. */
async function copySandboxTreeToHost(params: {
  readonly fs: WasmFileSystem;
  readonly guestPath: string;
  readonly hostPath: string;
  readonly isDirectory: boolean;
}): Promise<void> {
  const { fs, guestPath, hostPath, isDirectory } = params;
  if (!isDirectory) {
    mkdirSync(dirname(hostPath), { recursive: true });
    const bytes = await fs.readFile(guestPath);
    writeFileSync(hostPath, bytes);
    return;
  }

  mkdirSync(hostPath, { recursive: true });
  const entries = await fs.readDir(guestPath);
  for (const entry of entries) {
    const nextGuest = posix.join(guestPath, entry.name);
    const nextHost = join(hostPath, entry.name);
    if (entry.kind === "directory") {
      await copySandboxTreeToHost({ fs, guestPath: nextGuest, hostPath: nextHost, isDirectory: true });
    } else {
      const bytes = await fs.readFile(nextGuest);
      writeFileSync(nextHost, bytes);
    }
  }
}

/** Persist modified files for mounts opted into `syncOnClose: true`. */
export async function syncMountsBackToHost(params: {
  readonly fs: WasmFileSystem;
  readonly mounts: readonly ResolvedFsMount[];
}): Promise<void> {
  for (const mount of params.mounts) {
    if (!mount.syncOnClose) continue;
    await copySandboxTreeToHost({
      fs: params.fs,
      guestPath: mount.guestPath,
      hostPath: mount.hostPath,
      isDirectory: mount.isDirectory,
    });
  }
}
