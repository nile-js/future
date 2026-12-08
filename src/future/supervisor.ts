import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";
import { randomUUID } from "node:crypto";
import { Ok, safeTry } from "slang-ts";
import { hasDangerousCallbackPattern, isFileSource, sanitizeNodeExecArgv } from "./source-utils";
import { createMemoryPool } from "./memory-pool";
import { createPubSub, createMessageChannel } from "./pubsub";
import { createResourceManager } from "./resource-manager";
import { createActorRef, useSharedBox } from "./actor";
import { createGroupManager } from "./group-manager";
import { createDiagnosticsCollector } from "./diagnostics";
import { actorErr, actorFail, actorOk, toFutureError } from "./errors";
import { DEFAULT_REQUEST_TIMEOUT_MS, clampRequestTimeout } from "./envelope";
import { runFanOut } from "./fan-out";
import { capabilityMatches, capabilityUsable, extendCapability } from "./capability";
import { resolveMaxActors } from "./limits";
import { createPoolRunner, resolvePoolConfig } from "./pool-runner";
import type { PoolSlotHandle } from "./pool-runner";
import { executeWithSendPolicy, hasSendPolicy } from "./send-policy";
import type {
  ActorAddress,
  ActorCallback,
  ActorConfig,
  ActorDiagnostics,
  ActorErrorEvent,
  ActorEventMap,
  ActorEventName,
  ActorExitEvent,
  ActorGroup,
  ActorGroupConfig,
  ActorId,
  ActorRef,
  ActorSource,
  ActorStartEvent,
  ActorTarget,
  BoxEntry,
  Capability,
  CapabilityConstraints,
  CapabilityNamespace,
  CapabilityOpMessage,
  ChainableReader,
  ChildMessage,
  Cluster,
  ClusterRuntime,
  CommitMessage,
  DataNamespace,
  DataOptions,
  DataRef,
  FanOutOptions,
  FanOutPolicy,
  FanOutReport,
  FastCommitMessage,
  FmtType,
  FutureError,
  FutureResult,
  InboxEntry,
  InternalActorState,
  LinkMessage,
  Lock,
  MainToWorkerMessage,
  Message,
  MonitorMessage,
  ReleaseMessage,
  RemoteEnvelope,
  ReplyMessage,
  RequestToMessage,
  ResourceRequestMessage,
  SendOptions,
  SendPolicy,
  SendToMessage,
  ShareConfig,
  SpawnChildMessage,
  StateNamespace,
  StateOpMessage,
  Supervisor,
  SupervisorConfig,
  SupervisorDiagnostics,
  TerminateChildMessage,
  WorkerErrorMessage,
  WorkerSendMessage,
  WorkerToMainMessage,
  WriteRequestMessage,
} from "./types";

// ============================================================================
// ID generation
// ============================================================================

let idCounter = 0;
function generateId(prefix: string): string {
  return `${prefix}-${Date.now()}-${++idCounter}-${Math.random().toString(36).slice(2, 7)}`;
}

// ============================================================================
// Write request — queued when no FREE boxes available
// ============================================================================

type WriteRequest = {
  readonly actorId: ActorId;
  readonly msg: string;
  readonly fmt: FmtType;
  readonly share: ShareConfig;
  readonly resolve: (lock: Lock) => void;
  readonly reject: (error: Error) => void;
  readonly enqueuedAt: number;
};

const sharedTextDecoder = new TextDecoder();

// The hidden data actor's serialized body resolves these bare globals inside its
// worker. These declarations emit no code in the supervisor.
declare const dataCache: import("./data-cache").DataCache;
declare const __dataReply: (m: Message, data?: unknown) => void;

// ============================================================================
// Supervisor factory
// ============================================================================

/**
 * Create a supervisor that manages actor lifecycle, memory pool, resources,
 * inbox routing, authorization, lease-based cleanup, supervision groups,
 * and diagnostics.
 *
 * Per ADR 002: SAB is raw data only. All state tracked in BoxEntry[] plain objects.
 * Per ADR 003: Queue-based box assignment, no CAS.
 * Per ADR 004: Opportunistic lease cleanup on any interaction.
 */
export function createSupervisor(config: SupervisorConfig = {}): Supervisor {
  const id = generateId("supervisor");
  const nodeId = config.node ?? generateId("node");
  const maxActors = resolveMaxActors(config.maxActors);
  const memoryConfig = config.memory ?? { poolSize: 8, boxSize: "1mb" };
  const memoryPool = createMemoryPool({ poolSize: memoryConfig.poolSize, boxSize: memoryConfig.boxSize });
  // Companion lock-free slot table: 3 x Int32 per box ([state: 0=FREE 1=WORKER_WRITING 2=SUPERVISOR, epoch, ownerNumId]).
  // Keeps `memoryPool.sab` 100% pure data while collapsing uncontended Tier 2 writes from 4 hops to 2.
  const slotSab = new SharedArrayBuffer(memoryConfig.poolSize * 12);
  const slotView = new Int32Array(slotSab);
  let activeBoxCount = 0;
  let actorNumCounter = 0;
  const resourceManager = createResourceManager(config.resources);
  const pubSub = createPubSub();
  const supervisorStartListeners = new Set<(ev: ActorStartEvent) => void>();
  const supervisorExitListeners = new Set<(ev: ActorExitEvent) => void>();
  const supervisorErrorListeners = new Set<(ev: ActorErrorEvent) => void>();
  const diagCollector = createDiagnosticsCollector(config.diagnostics);

  const actors = new Map<ActorId, InternalActorState>();
  const defaultLeaseMs = config.timeouts?.defaultLeaseMs ?? 5000;
  const actorTimeouts = config.timeouts?.actorTimeouts ?? {};

  /** Sentinel ID for the main-thread reader (always authorized, excluded from refCount) */
  const MAIN_THREAD = "__main_thread__";
  const MAIN_THREAD_ADDRESS: ActorAddress = { node: nodeId, actor: MAIN_THREAD };
  const SYSTEM_ADDRESS: ActorAddress = { node: nodeId, actor: "__system__" };
  const MAIN_DATA_ADDRESS: ActorAddress = config.cluster
    ? { cluster: config.cluster.name, node: nodeId, actor: MAIN_THREAD }
    : MAIN_THREAD_ADDRESS;

  // Bounded JSON data cache served by this node (Phase 8). The cache lives in
  // the hidden data actor's worker; the supervisor only carries its policy.
  const dataCachePolicy = config.cluster?.config.policies?.dataCache;
  let dataActorRef: ActorRef | undefined;
  const stateStore = config.store;

  function statePrefix(address: ActorAddress): string {
    return `actor/${encodeURIComponent(address.cluster ?? "")}/${encodeURIComponent(address.node)}/${encodeURIComponent(address.actor)}/`;
  }

  function createStateNamespace(address: ActorAddress): StateNamespace {
    const prefix = statePrefix(address);
    const unavailable = <T>(): FutureResult<T> =>
      actorFail<T>("STORE_UNAVAILABLE", "Persistence is not configured (SupervisorConfig.store)");
    const message = (error: unknown): string => (error instanceof Error ? error.message : String(error));

    return Object.freeze({
      get: async (key: string) => {
        if (!stateStore) return unavailable<unknown>();
        try { return Ok(stateStore.get(prefix + key)) as FutureResult<unknown>; } catch (error) { return actorFail("DELIVERY_FAILED", message(error)); }
      },
      set: async (key: string, value: unknown) => {
        if (!stateStore) return unavailable<void>();
        try { stateStore.set(prefix + key, value); return actorOk(); } catch (error) { return actorFail<void>("DELIVERY_FAILED", message(error)); }
      },
      delete: async (key: string) => {
        if (!stateStore) return unavailable<void>();
        try { stateStore.delete(prefix + key); return actorOk(); } catch (error) { return actorFail<void>("DELIVERY_FAILED", message(error)); }
      },
      keys: async () => {
        if (!stateStore) return unavailable<readonly string[]>();
        try {
          const keys = stateStore.keys(prefix).map((key) => key.slice(prefix.length));
          return Ok(keys) as FutureResult<readonly string[]>;
        } catch (error) {
          return actorFail<readonly string[]>("DELIVERY_FAILED", message(error));
        }
      },
    });
  }

  const bootstrapExtension = import.meta.url.endsWith(".ts") ? "ts" : "js";
  const workerPath = fileURLToPath(new URL(`./worker-bootstrap.${bootstrapExtension}`, import.meta.url));

  // ============================================================================
  // BoxEntry[] — supervisor-side state tracking (replaces SAB state board)
  // ============================================================================

  const boxEntries: BoxEntry[] = Array.from({ length: memoryConfig.poolSize }, () => ({
    state: "FREE" as const,
    from: "",
    msg: "",
    type: "json" as FmtType,
    share: "owner" as ShareConfig,
    refCount: 0,
    expiresAt: 0,
    writer: null,
    readers: new Set<ActorId>(),
    epoch: 0,
    byteLength: 0,
  }));

  // ============================================================================
  // Per-actor inbox queues
  // ============================================================================

  const inboxes = new Map<ActorId, InboxEntry[]>();

  // ============================================================================
  // Address routing (Phase 3) — addresses are serializable identity; the
  // supervisor only resolves addresses it owns. Foreign nodes are Phase 4.
  // ============================================================================

  const addressToId = new Map<string, ActorId>();
  const addressKey = (address: ActorAddress): string =>
    `${address.cluster ?? ""}\u0000${address.node}\u0000${address.actor}`;

  /** Clusters this supervisor has bound (retained once per cluster). */
  const boundClusters = new Map<string, ClusterRuntime>();

  type PendingOutboundRequest = {
    readonly target: ActorAddress;
    readonly resolve: (result: FutureResult<Message>) => void;
    readonly timer: ReturnType<typeof setTimeout>;
  };
  type PendingInboundRequest = {
    readonly targetId: ActorId;
    readonly reply: (data?: unknown) => void;
    readonly fail: (error: FutureError) => void;
  };
  const outboundRequests = new Map<string, PendingOutboundRequest>();
  const inboundRequests = new Map<string, PendingInboundRequest>();

  // Capabilities — explicit resource authority layered over the resource manager.
  type CapabilityRecord = { readonly cap: Capability; remaining?: number };
  const capabilityRecords = new Map<string, CapabilityRecord>();
  const capabilityHolders = new Map<ActorId, Set<string>>();
  const enforceCapabilities = config.capabilities?.enforce === true;

  function registerCapabilities(actorId: ActorId, capabilities?: readonly Capability[]): void {
    if (!capabilities || capabilities.length === 0) return;
    const held = capabilityHolders.get(actorId) ?? new Set<string>();
    for (const capability of capabilities) {
      capabilityRecords.set(capability.id, { cap: capability, remaining: capability.maxUses });
      held.add(capability.id);
    }
    capabilityHolders.set(actorId, held);
  }

  function revokeCapability(id: string): void {
    capabilityRecords.delete(id);
    for (const [actorId, held] of capabilityHolders) {
      held.delete(id);
      if (held.size === 0) capabilityHolders.delete(actorId);
    }
  }

  function heldCapability(actorId: ActorId, ref: Capability | string): CapabilityRecord | undefined {
    const id = typeof ref === "string" ? ref : ref.id;
    if (!capabilityHolders.get(actorId)?.has(id)) return undefined;
    const record = capabilityRecords.get(id);
    if (!record || !capabilityUsable(record.cap)) return undefined;
    if (record.remaining !== undefined && record.remaining <= 0) return undefined;
    return record;
  }

  /** Check (and consume) authority for one resource call. */
  function authorizeResource(
    actorId: ActorId,
    resource: string,
    method: string,
  ): { readonly ok: true } | { readonly ok: false; readonly message: string } {
    if (!enforceCapabilities) return { ok: true };
    const held = capabilityHolders.get(actorId);
    if (!held) return { ok: false, message: `capability required for ${resource}.${method}` };

    for (const id of held) {
      const record = capabilityRecords.get(id);
      if (!record || !capabilityMatches(record.cap, resource, method)) continue;
      if (record.remaining !== undefined && record.remaining <= 0) continue;
      if (record.remaining !== undefined) {
        record.remaining--;
        if (record.remaining <= 0) revokeCapability(id);
      }
      return { ok: true };
    }
    return { ok: false, message: `capability required for ${resource}.${method}` };
  }

  function resolveCapabilityTarget(target: ActorRef | ActorAddress): FutureResult<ActorId> {
    const address = toAddress(target);
    if (address.node !== nodeId) {
      return actorFail<ActorId>("CLUSTER_MISMATCH", "Capabilities are local to a supervisor");
    }
    const targetId = addressToId.get(addressKey(address));
    if (!targetId) {
      return actorFail<ActorId>("UNKNOWN_ADDRESS", `Unknown actor address: ${address.node}/${address.actor}`);
    }
    return Ok(targetId) as FutureResult<ActorId>;
  }

  /** Hidden worker that serves this node's data cache over internal messages. */
  function ensureDataActor(): ActorRef | undefined {
    if (!config.cluster) return undefined;
    if (dataActorRef) return dataActorRef;

    const callback: ActorCallback = (_self, msg, ctx) => {
      ctx.match(msg, {
        __data_put: (m) => {
          const payload = m.data as { key?: unknown; value?: unknown; ttlMs?: unknown };
          if (typeof payload?.key !== "string") {
            __dataReply(m, { ok: false, error: "Data put requires a key" });
            return;
          }
          const result = dataCache.put(
            payload.key,
            payload.value,
            typeof payload.ttlMs === "number" ? payload.ttlMs : undefined,
          );
          __dataReply(m, result.ok ? { ok: true } : { ok: false, error: result.error });
        },
        __data_get: (m) => {
          const key = (m.data as { key?: unknown })?.key;
          if (typeof key !== "string") {
            __dataReply(m, { found: false });
            return;
          }
          const result = dataCache.get(key);
          __dataReply(m, result.found ? { found: true, value: result.value } : { found: false });
        },
        __data_delete: (m) => {
          const key = (m.data as { key?: unknown })?.key;
          __dataReply(m, { deleted: typeof key === "string" ? dataCache.delete(key) : false });
        },
        _: (m) => __dataReply(m, { ok: false, error: `Unknown data op: ${m.msg}` }),
      });
    };

    const spawned = safeTry(() =>
      spawnActor(callback, { cluster: config.cluster, internal: true }),
    );
    if (spawned.isErr) return undefined;
    dataActorRef = spawned.value;
    return dataActorRef;
  }

  function dataTargetFor(from: ActorAddress): { readonly from: ActorAddress; readonly actor: ActorRef } | undefined {
    if (!config.cluster || from.cluster !== config.cluster.name) return undefined;
    const actor = ensureDataActor();
    return actor ? { from, actor } : undefined;
  }

  function createDataNamespace(from: ActorAddress): DataNamespace {
    return Object.freeze({
      put: async (value: unknown, options?: DataOptions) => {
        const target = dataTargetFor(from);
        if (!target) return actorFail<DataRef>("CLUSTER_MISMATCH", "Data references require a cluster-bound supervisor and actor");
        const { actor } = target;
        const key = randomUUID();
        const result = await routeRequest(
          from,
          { cluster: from.cluster!, node: nodeId, actor: actor.id },
          "__data_put",
          { key, value, ttlMs: options?.ttlMs },
          5000,
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<DataRef>(err.category, err.message);
        }

        const reply = result.value.data as { ok?: boolean; error?: string };
        if (!reply?.ok) return actorFail<DataRef>("DELIVERY_FAILED", reply?.error ?? "Could not store data value");
        return Ok({ cluster: from.cluster!, node: nodeId, actor: actor.id, key }) as FutureResult<DataRef>;
      },
      get: async (ref: DataRef) => {
        if (!config.cluster || ref.cluster !== config.cluster.name) {
          return actorFail<unknown>("CLUSTER_MISMATCH", "Data reference is not for this cluster");
        }
        const result = await routeRequest(
          from,
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_get",
          { key: ref.key },
          5000,
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<unknown>(err.category, err.message);
        }

        const reply = result.value.data as { found?: boolean; value?: unknown };
        if (!reply?.found) return actorFail<unknown>("DATA_NOT_FOUND", `Data key not found: ${ref.key}`);
        return Ok(reply.value) as FutureResult<unknown>;
      },
      delete: async (ref: DataRef) => {
        if (!config.cluster || ref.cluster !== config.cluster.name) {
          return actorFail<void>("CLUSTER_MISMATCH", "Data reference is not for this cluster");
        }
        const result = await routeRequest(
          from,
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_delete",
          { key: ref.key },
          5000,
        );
        if (result.isErr) {
          const err = toFutureError(result);
          return actorFail<void>(err.category, err.message);
        }

        const reply = result.value.data as { deleted?: boolean };
        if (!reply?.deleted) return actorFail<void>("DATA_NOT_FOUND", `Data key not found: ${ref.key}`);
        return actorOk();
      },
    });
  }

  function createCapabilityNamespace(actorId: ActorId): CapabilityNamespace {
    return Object.freeze({
      share: async (ref: Capability | string, to: ActorRef | ActorAddress) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<Capability>("AUTH_FAILED", "Capability not held");
        if (!record.cap.shareable) return actorFail<Capability>("AUTH_FAILED", "Capability is not shareable");
        const target = resolveCapabilityTarget(to);
        if (target.isErr) {
          const err = toFutureError(target);
          return actorFail<Capability>(err.category, err.message);
        }
        const held = capabilityHolders.get(target.value) ?? new Set<string>();
        held.add(record.cap.id);
        capabilityHolders.set(target.value, held);
        return Ok(record.cap) as FutureResult<Capability>;
      },
      transfer: async (ref: Capability | string, to: ActorRef | ActorAddress) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<void>("AUTH_FAILED", "Capability not held");
        if (!record.cap.transferable) return actorFail<void>("AUTH_FAILED", "Capability is not transferable");
        const target = resolveCapabilityTarget(to);
        if (target.isErr) {
          const err = toFutureError(target);
          return actorFail<void>(err.category, err.message);
        }

        const senderHeld = capabilityHolders.get(actorId);
        senderHeld?.delete(record.cap.id);
        if (senderHeld && senderHeld.size === 0) capabilityHolders.delete(actorId);
        const held = capabilityHolders.get(target.value) ?? new Set<string>();
        held.add(record.cap.id);
        capabilityHolders.set(target.value, held);
        return actorOk();
      },
      extend: async (ref: Capability | string, constraints: CapabilityConstraints) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<Capability>("AUTH_FAILED", "Capability not held");

        if (
          constraints.maxUses !== undefined
          && (!Number.isInteger(constraints.maxUses) || constraints.maxUses < 1)
        ) {
          return actorFail<Capability>("AUTH_FAILED", "maxUses must be a positive integer");
        }

        let derived: Capability;
        try {
          derived = extendCapability(record.cap, constraints);
        } catch (error) {
          return actorFail<Capability>("AUTH_FAILED", error instanceof Error ? error.message : String(error));
        }

        if (record.remaining !== undefined) {
          const budget = record.remaining;
          if (budget <= 0) return actorFail<Capability>("AUTH_FAILED", "Capability has no uses remaining");
          const maxUses = Math.min(constraints.maxUses ?? budget, budget);
          derived = Object.freeze({ ...derived, maxUses });
          record.remaining = budget - maxUses;
        }

        capabilityRecords.set(derived.id, { cap: derived, remaining: derived.maxUses });
        const held = capabilityHolders.get(actorId) ?? new Set<string>();
        held.add(derived.id);
        capabilityHolders.set(actorId, held);
        return Ok(derived) as FutureResult<Capability>;
      },
    });
  }

  /** Public supervision APIs accept either an ActorRef or a bare address. */
  const toAddress = (target: ActorRef | ActorAddress): ActorAddress =>
    "address" in target ? target.address : target;

  /** Resolve a live target from an instance id or an address. */
  function resolveTargetId(target: ActorId | ActorAddress): ActorId | undefined {
    if (typeof target === "string") return actors.has(target) ? target : undefined;
    return addressToId.get(addressKey(target));
  }

  /**
   * Assign the routable address for a new actor. `name` doubles as the
   * timeout-override key, so it must be unique among live actors.
   */
  function registerAddress(actorId: ActorId, options?: ActorConfig): ActorAddress {
    const address: ActorAddress = {
      ...(options?.cluster ? { cluster: options.cluster.name } : {}),
      node: nodeId,
      actor: options?.name ?? actorId,
    };
    const key = addressKey(address);
    const existing = addressToId.get(key);
    if (existing) {
      const live = actors.get(existing);
      if (live && !live.terminated) {
        throw new Error(`Actor address already in use: ${nodeId}/${address.actor}`);
      }
      addressToId.delete(key);
    }
    addressToId.set(key, actorId);
    return address;
  }

  // ============================================================================
  // Write queue (FIFO box assignment)
  // ============================================================================

  const writeQueue: WriteRequest[] = [];

  // ============================================================================
  // Lease cleanup (ADR 004: opportunistic on any interaction)
  // ============================================================================

  function checkLeases(): void {
    if (activeBoxCount === 0) return;
    const now = Date.now();
    for (let i = 0; i < memoryConfig.poolSize; i++) {
      const entry = boxEntries[i]!;
      if (entry.state === "FREE") continue;
      if (entry.expiresAt === 0 || now <= entry.expiresAt) continue;

      // Lease expired — force-release
      if (entry.state === "WRITING" && entry.writer) {
        terminateActor(entry.writer, "lease_expired");
      }
      if (entry.state === "READY") {
        for (const readerId of entry.readers) {
          const readerState = actors.get(readerId);
          if (readerState && !readerState.terminated) {
            // Remove inbox entries for this box
            const inbox = inboxes.get(readerId);
            if (inbox) {
              const filtered = inbox.filter((e) => e.handle.boxIndex !== i);
              inboxes.set(readerId, filtered);
            }
          }
        }
      }
      resetBoxEntry(i);
      serveWriteQueue();
    }
  }

  function resetBoxEntry(boxIndex: number): void {
    const entry = boxEntries[boxIndex]!;
    if (entry.state !== "FREE") {
      activeBoxCount = Math.max(0, activeBoxCount - 1);
    }
    entry.state = "FREE";
    entry.from = "";
    entry.msg = "";
    entry.type = "json";
    entry.share = "owner";
    entry.refCount = 0;
    entry.expiresAt = 0;
    entry.writer = null;
    entry.readers.clear();
    entry.epoch = Atomics.add(slotView, boxIndex * 3 + 1, 1) + 1;
    entry.byteLength = 0;
    Atomics.store(slotView, boxIndex * 3 + 2, 0);
    // Keep slot reserved at 2 while waiters are queued so serveWriteQueue() preserves strict FIFO fairness.
    Atomics.store(slotView, boxIndex * 3, writeQueue.length === 0 ? 0 : 2);
  }

  // ============================================================================
  // Write queue service
  // ============================================================================

  function serveWriteQueue(): void {
    while (writeQueue.length > 0) {
      let freeIndex = -1;
      for (let i = 0; i < memoryConfig.poolSize; i++) {
        if (boxEntries[i]!.state !== "FREE") continue;
        const cur = Atomics.load(slotView, i * 3);
        if (cur === 2 || (cur === 0 && Atomics.compareExchange(slotView, i * 3, 0, 2) === 0)) {
          freeIndex = i;
          break;
        }
      }
      if (freeIndex === -1) break;

      const req = writeQueue.shift()!;
      const actorState = actors.get(req.actorId);
      if (!actorState || actorState.terminated) {
        if (writeQueue.length === 0) Atomics.store(slotView, freeIndex * 3, 0);
        continue;
      }

      const epoch = Atomics.add(slotView, freeIndex * 3 + 1, 1) + 1;
      Atomics.store(slotView, freeIndex * 3 + 2, actorState.numericId ?? 0);

      const entry = boxEntries[freeIndex]!;
      entry.state = "WRITING";
      entry.from = req.actorId;
      entry.msg = req.msg;
      entry.type = req.fmt;
      entry.share = req.share;
      entry.writer = req.actorId;
      entry.epoch = epoch;
      activeBoxCount++;

      const leaseMs = actorTimeouts[actorState.config.name ?? ""] ?? defaultLeaseMs;
      entry.expiresAt = Date.now() + leaseMs;

      diagCollector.recordWriteQueueWait(Date.now() - req.enqueuedAt);
      diagCollector.recordWriteQueueDepth(writeQueue.length);

      const lock: Lock = { boxIndex: freeIndex, epoch };
      req.resolve(lock);
    }

    // Release any slot left reserved at state 2 if terminated waiters drained the queue
    if (writeQueue.length === 0) {
      for (let i = 0; i < memoryConfig.poolSize; i++) {
        if (boxEntries[i]!.state === "FREE" && Atomics.load(slotView, i * 3) === 2) {
          Atomics.store(slotView, i * 3, 0);
        }
      }
    }
  }

  // ============================================================================
  // Authorization — compute readers for a box based on ShareConfig
  // ============================================================================

  function computeReaders(writerId: ActorId, share: ShareConfig): Set<ActorId> {
    const readers = new Set<ActorId>();

    if (share === "owner") {
      // Main-thread subscribers always receive Tier 2 data (ADR 007, ADR 008)
      readers.add(MAIN_THREAD);
    } else if (share === "group") {
      // All actors in the same supervision group
      const group = groupManager.getGroupForActor(writerId);
      if (group) {
        for (const actorId of group.actorIds) {
          readers.add(actorId);
        }
      }
    } else if (share === "linked") {
      // Actors linked to the writer
      const writerState = actors.get(writerId);
      if (writerState) {
        for (const linkedId of writerState.linkedActors) {
          readers.add(linkedId);
        }
      }
    } else if (Array.isArray(share)) {
      // Explicit allowlist
      for (const actorId of share) {
        readers.add(actorId);
      }
    }

    return readers;
  }

  function canRead(actorId: ActorId, entry: BoxEntry): boolean {
    return entry.readers.has(actorId);
  }

  // ============================================================================
  // Worker message handlers
  // ============================================================================

  type PendingMessageAck = {
    readonly actorId: ActorId;
    readonly resolve: (result: FutureResult<void>) => void;
  };
  const pendingMessageAcks = new Map<string, PendingMessageAck>();

  /** Deliver a Tier 1 message into an actor's worker mailbox. */
  function deliverToActor(targetId: ActorId, message: Message): FutureResult<void> {
    const target = actors.get(targetId);
    if (!target || target.terminated) {
      return actorErr("ACTOR_STOPPED", `Actor is stopped: ${message.msg}`);
    }

    const channel = getChannelForActor(targetId);
    if (!channel) {
      return actorErr("DELIVERY_FAILED", `Actor has no delivery path: ${targetId}`);
    }
    const sent = safeTry(() => channel.send({ type: "MSG", data: message } as MainToWorkerMessage));
    return sent.isErr ? actorErr("DELIVERY_FAILED", sent.error) : actorOk();
  }

  /** Deliver a Tier 1 message and await worker handler completion. */
  function deliverToActorWithCompletion(
    targetId: ActorId,
    message: Message,
    signal?: AbortSignal,
  ): Promise<FutureResult<void>> {
    const target = actors.get(targetId);
    if (!target || target.terminated) {
      return Promise.resolve(actorErr("ACTOR_STOPPED", `Actor is stopped: ${message.msg}`));
    }
    const channel = getChannelForActor(targetId);
    if (!channel) {
      return Promise.resolve(actorErr("DELIVERY_FAILED", `Actor has no delivery path: ${targetId}`));
    }

    return new Promise<FutureResult<void>>((resolve) => {
      const ackId = generateId("ack");
      const onAbort = () => {
        pendingMessageAcks.delete(ackId);
        resolve(actorErr("SEND_TIMEOUT", `Actor did not finish processing: ${message.msg}`));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      pendingMessageAcks.set(ackId, {
        actorId: targetId,
        resolve: (result) => {
          signal?.removeEventListener("abort", onAbort);
          resolve(result);
        },
      });
      const sent = safeTry(() => channel.send({ type: "MSG", data: message, ackId } as MainToWorkerMessage));
      if (sent.isErr) {
        signal?.removeEventListener("abort", onAbort);
        pendingMessageAcks.delete(ackId);
        resolve(actorErr("DELIVERY_FAILED", sent.error));
      }
    });
  }

  type PooledDeliverer = (msg: string, data: unknown, from: ActorAddress, signal?: AbortSignal) => Promise<FutureResult<void>>;
  const pooledDeliverers = new Map<string, PooledDeliverer>();
  const pooledStops = new Map<string, () => Promise<void>>();

  /** Bind (once) and retain a cluster for this supervisor. */
  function bindCluster(cluster: Cluster | undefined): ClusterRuntime | undefined {
    if (!cluster) return undefined;
    const existing = boundClusters.get(cluster.name);
    if (existing) return existing;
    const runtime = cluster as ClusterRuntime;
    runtime.retain(nodeId);
    runtime.onEnvelope((envelope) => handleRemoteEnvelope(envelope));
    runtime.onRequest((envelope, reply, fail) => handleInboundRequest(envelope, reply, fail));
    boundClusters.set(cluster.name, runtime);
    return runtime;
  }

  /** Inbound cluster envelope -> node-local actor delivery. */
  function handleRemoteEnvelope(envelope: RemoteEnvelope): void {
    if (envelope.to.node !== nodeId) return;
    const key = addressKey(envelope.to);
    const poolDeliver = pooledDeliverers.get(key);
    if (poolDeliver) {
      void poolDeliver(envelope.msg, envelope.data, envelope.from);
      return;
    }
    const targetId = addressToId.get(key);
    if (!targetId) return;
    deliverToActor(targetId, { msg: envelope.msg, data: envelope.data, from: envelope.from });
  }

  const isActorTarget = (value: unknown): value is ActorTarget =>
    typeof value === "object"
    && value !== null
    && ("address" in value || ("node" in value && "actor" in value));

  const resolveClusterTarget = (target: ActorAddress, defaultCluster?: string): ActorAddress => {
    if (target.cluster !== undefined || defaultCluster === undefined) return target;
    if (target.node === nodeId) {
      const rawKey = addressKey(target);
      if (addressToId.has(rawKey) || pooledDeliverers.has(rawKey)) return target;
    }
    return { ...target, cluster: defaultCluster };
  };

  /** Route a directed message from `from` to `to`. */
  async function routeSend(
    from: ActorAddress,
    to: ActorAddress,
    msg: string,
    data?: unknown,
    completionSignal?: AbortSignal,
  ): Promise<FutureResult<void>> {
    if ((from.cluster ?? null) !== (to.cluster ?? null)) {
      return actorErr(
        "CLUSTER_MISMATCH",
        `Actors belong to different clusters: ${from.cluster ?? "local"} vs ${to.cluster ?? "local"}`,
      );
    }

    if (to.node === nodeId) {
      const key = addressKey(to);
      const poolDeliver = pooledDeliverers.get(key);
      if (poolDeliver) {
        return poolDeliver(msg, data, from, completionSignal);
      }
      const targetId = addressToId.get(key);
      if (!targetId) {
        return actorErr("UNKNOWN_ADDRESS", `Unknown actor address: ${to.node}/${to.actor}`);
      }
      if (completionSignal) {
        return deliverToActorWithCompletion(targetId, { msg, data, from }, completionSignal);
      }
      return deliverToActor(targetId, { msg, data, from });
    }

    if (!to.cluster) {
      return actorErr("CLUSTER_MISMATCH", "Unclustered actors are local-only");
    }
    const cluster = boundClusters.get(to.cluster);
    if (!cluster) {
      return actorErr("UNKNOWN_NODE", `Cluster not bound: ${to.cluster}`);
    }
    return cluster.sendDirected({ from, to, msg, data });
  }

  /** Internal round-trip used only by cluster data references. */
  async function routeRequest(
    from: ActorAddress,
    to: ActorAddress,
    msg: string,
    data?: unknown,
    timeoutOverrideMs?: number,
  ): Promise<FutureResult<Message>> {
    if ((from.cluster ?? null) !== (to.cluster ?? null)) {
      return actorFail<Message>(
        "CLUSTER_MISMATCH",
        `Actors belong to different clusters: ${from.cluster ?? "local"} vs ${to.cluster ?? "local"}`,
      );
    }
    const timeoutMs = clampRequestTimeout(timeoutOverrideMs, DEFAULT_REQUEST_TIMEOUT_MS);

    if (to.node === nodeId) {
      const targetId = addressToId.get(addressKey(to));
      if (!targetId) {
        return actorFail<Message>("UNKNOWN_ADDRESS", `Unknown actor address: ${to.node}/${to.actor}`);
      }
      return new Promise<FutureResult<Message>>((resolve) => {
        const id = randomUUID();
        const timer = setTimeout(() => {
          outboundRequests.delete(id);
          resolve(actorFail<Message>("SEND_TIMEOUT", `Timed out waiting for ${to.actor}`));
        }, timeoutMs);
        outboundRequests.set(id, { target: to, resolve, timer });

        const delivery = deliverToActor(targetId, { msg, data, from, id });
        if (delivery.isErr) {
          clearTimeout(timer);
          outboundRequests.delete(id);
          const err = toFutureError(delivery);
          resolve(actorFail<Message>(err.category, err.message));
        }
      });
    }

    if (!to.cluster) {
      return actorFail<Message>("CLUSTER_MISMATCH", "Unclustered actors are local-only");
    }
    const cluster = boundClusters.get(to.cluster);
    if (!cluster) {
      return actorFail<Message>("UNKNOWN_NODE", `Cluster not bound: ${to.cluster}`);
    }

    const reply = await cluster.requestDirected({ from, to, msg, data, timeoutMs });
    if (reply.isErr) {
      const err = toFutureError(reply);
      return actorFail<Message>(err.category, err.message);
    }
    return Ok({ msg: reply.value.msg, data: reply.value.data, from: reply.value.from }) as FutureResult<Message>;
  }

  /** Internal data-actor reply handler. */
  function handleActorReply(actorId: ActorId, id: string | undefined, data?: unknown): boolean {
    if (!id) return false;

    const outbound = outboundRequests.get(id);
    if (outbound) {
      const state = actors.get(actorId);
      if (!state || addressKey(state.address) !== addressKey(outbound.target)) return false;

      clearTimeout(outbound.timer);
      outboundRequests.delete(id);
      outbound.resolve(Ok({ msg: "reply", data, from: state.address }) as FutureResult<Message>);
      return true;
    }

    const inbound = inboundRequests.get(id);
    if (inbound && inbound.targetId === actorId) {
      inbound.reply(data);
      return true;
    }
    return false;
  }

  /** Inbound cluster request -> local hidden data actor. */
  function handleInboundRequest(
    envelope: RemoteEnvelope,
    reply: (data?: unknown) => void,
    fail: (error: FutureError) => void,
  ): (() => void) | void {
    const targetId = addressToId.get(addressKey(envelope.to));
    if (!targetId) {
      fail({ category: "UNKNOWN_ADDRESS", message: `Unknown actor address: ${envelope.to.node}/${envelope.to.actor}` });
      return;
    }

    const id = envelope.id;
    inboundRequests.set(id, {
      targetId,
      reply: (data) => {
        inboundRequests.delete(id);
        reply(data);
      },
      fail: (error) => {
        inboundRequests.delete(id);
        fail(error);
      },
    });

    const delivery = deliverToActor(targetId, {
      msg: envelope.msg,
      data: envelope.data,
      from: envelope.from,
      id,
    });
    if (delivery.isErr) {
      inboundRequests.delete(id);
      fail(toFutureError(delivery));
      return;
    }

    return () => inboundRequests.delete(id);
  }

  function handleSend(actorId: ActorId, msg: string, data?: unknown): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;
    checkLeases();
    diagCollector.recordActorMessage(actorId);
    state.messagesSent++;
    state.lastHeartbeatAt = Date.now();

    const message: Message = { msg, data, from: state.address };
    for (const fn of state.subscribers) {
      fn(message);
    }
    if (pubSub.subscriberCount() > 0) {
      pubSub.publish(message);
    }
  }

  function handleHeartbeat(actorId: ActorId): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;
    diagCollector.recordActorHeartbeat(actorId);
    state.heartbeats++;
    state.lastHeartbeatAt = Date.now();
    // Reset leases for boxes where this actor is writer
    const leaseMs = actorTimeouts[state.config.name ?? ""] ?? defaultLeaseMs;
    for (let i = 0; i < memoryConfig.poolSize; i++) {
      const entry = boxEntries[i]!;
      if (entry.writer === actorId && entry.state !== "FREE") {
        entry.expiresAt = Date.now() + leaseMs;
      }
    }
  }

  /**
   * Claim a FREE box for a writer — shared by worker WRITE_REQUEST and main-thread
   * ctx.write. Returns the lock, or null when the pool is exhausted (caller
   * queues) or the actor is gone.
   */
  function claimFreeBox(
    actorId: ActorId,
    req: { msg: string; fmt: FmtType; share: ShareConfig },
  ): Lock | null {
    const state = actors.get(actorId);
    if (!state || state.terminated) return null;

    let freeIndex = -1;
    for (let i = 0; i < memoryConfig.poolSize; i++) {
      if (boxEntries[i]!.state !== "FREE") continue;
      if (Atomics.compareExchange(slotView, i * 3, 0, 2) === 0) {
        freeIndex = i;
        break;
      }
    }
    if (freeIndex === -1) return null;

    const epoch = Atomics.add(slotView, freeIndex * 3 + 1, 1) + 1;
    Atomics.store(slotView, freeIndex * 3 + 2, state.numericId ?? 0);

    const entry = boxEntries[freeIndex]!;
    entry.state = "WRITING";
    entry.from = actorId;
    entry.msg = req.msg;
    entry.type = req.fmt;
    entry.share = req.share;
    entry.writer = actorId;
    entry.epoch = epoch;
    activeBoxCount++;

    const leaseMs = actorTimeouts[state.config.name ?? ""] ?? defaultLeaseMs;
    entry.expiresAt = Date.now() + leaseMs;

    return { boxIndex: freeIndex, epoch };
  }

  function handleFastCommit(actorId: ActorId, m: FastCommitMessage): void {
    const boxIndex = m.lock.boxIndex;
    const entry = boxEntries[boxIndex];
    if (!entry) return;

    const state = actors.get(actorId);
    if (!state || state.terminated) {
      Atomics.store(slotView, boxIndex * 3 + 2, 0);
      Atomics.store(slotView, boxIndex * 3, writeQueue.length === 0 ? 0 : 2);
      serveWriteQueue();
      return;
    }

    entry.state = "WRITING";
    entry.from = actorId;
    entry.msg = m.msg;
    entry.type = m.fmt;
    entry.share = m.share ?? "owner";
    entry.writer = actorId;
    entry.epoch = m.lock.epoch;
    activeBoxCount++;

    handleCommit(actorId, m.lock, m.lock.byteLength);
  }

  function handleWriteRequest(
    actorId: ActorId,
    msg: { msg: string; fmt: FmtType; share: ShareConfig },
    channel: ReturnType<typeof createMessageChannel>,
  ): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;
    checkLeases();

    const lock = claimFreeBox(actorId, { msg: msg.msg, fmt: msg.fmt, share: msg.share ?? "owner" });
    if (lock) {
      channel.send({ type: "WRITE_GRANTED", lock } as MainToWorkerMessage);
    } else {
      // Queue the request
      writeQueue.push({
        actorId,
        msg: msg.msg,
        fmt: msg.fmt,
        share: msg.share ?? "owner",
        resolve: (lock) => {
          channel.send({ type: "WRITE_GRANTED", lock } as MainToWorkerMessage);
        },
        reject: () => {},
        enqueuedAt: Date.now(),
      });
      diagCollector.recordWriteQueueDepth(writeQueue.length);
    }
  }

  function handleCommit(actorId: ActorId, lock: Lock, byteLength?: number): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;

    const entry = boxEntries[lock.boxIndex];
    if (!entry || entry.epoch !== lock.epoch) return;
    if (entry.state !== "WRITING" || entry.writer !== actorId) return;

    // Mark READY
    entry.state = "READY";
    const resolvedLength = byteLength ?? lock.byteLength;
    entry.byteLength = resolvedLength !== undefined
      ? Math.min(Math.max(0, resolvedLength), memoryPool.boxSize)
      : memoryPool.boxSize;
    const leaseMs = actorTimeouts[state.config.name ?? ""] ?? defaultLeaseMs;
    entry.expiresAt = Date.now() + leaseMs;
    const committedHandle: Lock = { boxIndex: lock.boxIndex, epoch: lock.epoch, byteLength: entry.byteLength };

    // Compute authorized readers (exclude writer — they already have the data)
    const readers = computeReaders(actorId, entry.share);
    readers.delete(actorId); // Writer doesn't need INBOX, never releases

    // Main-thread readers are tracked in readers set but not counted in refCount
    // (main thread always has access; refCount tracks worker readers only)
    const mainThreadReader = readers.has(MAIN_THREAD);
    readers.delete(MAIN_THREAD);

    entry.readers = readers;
    entry.refCount = readers.size;

    diagCollector.recordRefCount(lock.boxIndex, entry.refCount);

    // Deliver INBOX to authorized readers
    for (const readerId of readers) {
      const readerState = actors.get(readerId);
      if (!readerState || readerState.terminated) continue;

      const inboxEntry: InboxEntry = {
        handle: committedHandle,
        from: state.address,
        msg: entry.msg,
        type: entry.type,
      };

      if (!inboxes.has(readerId)) {
        inboxes.set(readerId, []);
      }
      inboxes.get(readerId)!.push(inboxEntry);

      diagCollector.recordInboxDepth(readerId, inboxes.get(readerId)!.length);

      const readerChannel = getChannelForActor(readerId);
      if (readerChannel) {
        readerChannel.send({
          type: "INBOX",
          handle: inboxEntry.handle,
          from: inboxEntry.from,
          msg: inboxEntry.msg,
          fmt: inboxEntry.type,
        } as MainToWorkerMessage);
      }

      diagCollector.recordAuthorizationEvent(true);
    }

    // Deliver to main-thread actor and supervisor subscribers directly (no worker channel needed)
    if (mainThreadReader && (state.subscribers.size > 0 || pubSub.subscriberCount() > 0)) {
      const message: Message = {
        msg: entry.msg,
        type: entry.type,
        handle: committedHandle,
        from: state.address,
      };
      for (const fn of state.subscribers) {
        fn(message);
      }
      if (pubSub.subscriberCount() > 0) {
        pubSub.publish(message);
      }
      diagCollector.recordAuthorizationEvent(true);
    }

    state.lastHeartbeatAt = Date.now();
  }

  function handleRelease(actorId: ActorId, lock: Lock): void {
    const entry = boxEntries[lock.boxIndex];
    if (!entry || entry.epoch !== lock.epoch) return;

    entry.refCount = Math.max(0, entry.refCount - 1);
    diagCollector.recordRefCount(lock.boxIndex, entry.refCount);

    if (entry.refCount <= 0) {
      resetBoxEntry(lock.boxIndex);
      serveWriteQueue();
    }
  }

  async function handleResourceRequest(
    actorId: ActorId,
    msg: { resource: string; method: string; args: unknown; id: string },
    channel: ReturnType<typeof createMessageChannel>,
  ): Promise<void> {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;
    checkLeases();
    state.lastHeartbeatAt = Date.now();

    const auth = authorizeResource(actorId, msg.resource, msg.method);
    if (!auth.ok) {
      channel.send({ type: "RESOURCE_ERROR", id: msg.id, error: auth.message } as MainToWorkerMessage);
      return;
    }

    const start = performance.now();
    const result = await safeTry(() => resourceManager.execute(msg.resource, msg.method, msg.args));
    diagCollector.recordResourceCall(performance.now() - start);

    if (result.isOk) {
      channel.send({ type: "RESOURCE_RESPONSE", id: msg.id, result: result.value } as MainToWorkerMessage);
    } else {
      channel.send({ type: "RESOURCE_ERROR", id: msg.id, error: result.error } as MainToWorkerMessage);
    }
  }

  function handleLink(senderId: ActorId, target: ActorAddress): void {
    const state = actors.get(senderId);
    const otherId = resolveTargetId(target);
    const other = otherId ? actors.get(otherId) : undefined;
    if (!state || !other || !otherId) return;
    state.linkedActors.add(otherId);
    other.linkedActors.add(senderId);
  }

  function handleMonitor(senderId: ActorId, target: ActorAddress): void {
    const state = actors.get(senderId);
    const otherId = resolveTargetId(target);
    if (!state || !otherId) return;
    state.monitoredActors.add(otherId);
  }

  function handleReady(actorId: ActorId): void {
    const state = actors.get(actorId);
    if (!state || state.terminated || state.started) return;
    state.started = true;
    state.startedAt = Date.now();
    const event: ActorStartEvent = { id: actorId, address: state.address, startedAt: state.startedAt };
    for (const fn of [...state.startListeners]) fn(event);
    for (const fn of [...supervisorStartListeners]) fn(event);
  }

  function emitActorError(state: InternalActorState, error: string): void {
    const event: ActorErrorEvent = { id: state.id, address: state.address, error, timestamp: Date.now() };
    for (const fn of [...state.errorListeners]) fn(event);
    for (const fn of [...supervisorErrorListeners]) fn(event);
  }

  function handleError(actorId: ActorId, error: string): void {
    const state = actors.get(actorId);
    if (state && !state.terminated) {
      emitActorError(state, error);
    }
    terminateActor(actorId, `error: ${error}`);
  }

  // Channel lookup for delivering INBOX messages
  const actorChannels = new Map<ActorId, ReturnType<typeof createMessageChannel>>();
  const pendingTerminations = new Set<Promise<unknown>>();
  let shuttingDown = false;

  function getChannelForActor(actorId: ActorId): ReturnType<typeof createMessageChannel> | undefined {
    return actorChannels.get(actorId);
  }

  /** Message type → handler map */
  const messageHandlers: Record<string, (actorId: ActorId, msg: WorkerToMainMessage, channel: ReturnType<typeof createMessageChannel>) => void | Promise<void>> = {
    READY: (actorId) => handleReady(actorId),
    SEND: (actorId, msg) => {
      const m = msg as WorkerSendMessage;
      handleSend(actorId, m.msg, m.data);
    },
    HEARTBEAT: (actorId) => handleHeartbeat(actorId),
    WRITE_REQUEST: (actorId, msg, channel) => {
      const m = msg as WriteRequestMessage;
      handleWriteRequest(actorId, m, channel);
    },
    COMMIT: (actorId, msg) => {
      const m = msg as CommitMessage;
      handleCommit(actorId, m.lock, m.byteLength);
    },
    FAST_COMMIT: (actorId, msg) => {
      handleFastCommit(actorId, msg as FastCommitMessage);
    },
    RELEASE: (actorId, msg) => handleRelease(actorId, (msg as ReleaseMessage).lock),
    RESOURCE_REQUEST: (actorId, msg, channel) =>
      handleResourceRequest(actorId, msg as ResourceRequestMessage, channel),
    LINK: (actorId, msg) => {
      const m = msg as LinkMessage;
      handleLink(m.fromId ?? actorId, m.address);
    },
    MONITOR: (actorId, msg) => {
      const m = msg as MonitorMessage;
      handleMonitor(m.fromId ?? actorId, m.address);
    },
    ERROR: (actorId, msg) => handleError(actorId, (msg as WorkerErrorMessage).error),
    SPAWN_CHILD: (_actorId, msg, channel) => {
      const request = msg as SpawnChildMessage;
      try {
        const cluster = request.cluster ? boundClusters.get(request.cluster) : undefined;
        let childSource: ActorSource;
        if (request.file) {
          childSource = { file: request.file };
        } else if (request.callback) {
          const callbackString = request.callback;
          if (hasDangerousCallbackPattern(callbackString)) {
            throw new Error("Callback contains potentially dangerous code patterns");
          }
          const callback = new Function("return " + callbackString)() as ActorCallback;
          if (typeof callback !== "function") throw new Error("Invalid callback: not a function");
          childSource = callback;
        } else {
          throw new Error("SPAWN_CHILD requires callback or file");
        }
        const child = spawnActor(childSource, { ...request.config, cluster });
        channel.send({
          type: "CHILD_SPAWNED",
          requestId: request.requestId,
          childId: child.id,
          address: child.address,
        } as MainToWorkerMessage);
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        channel.send({
          type: "CHILD_SPAWN_ERROR",
          requestId: request.requestId,
          error: errorMessage,
        } as MainToWorkerMessage);
      }
    },
    TERMINATE_CHILD: (_actorId, msg) => terminateActor((msg as TerminateChildMessage).childId),
    CHILD_MESSAGE: (_actorId, msg) => {
      const { childId, data } = msg as ChildMessage;
      const childChannel = getChannelForActor(childId);
      if (childChannel) {
        childChannel.send({ type: "MSG", data } as MainToWorkerMessage);
      }
    },
    SEND_TO: async (actorId, msg, channel) => {
      const request = msg as SendToMessage;
      const sender = actors.get(actorId);
      if (!sender || sender.terminated) {
        channel.send({
          type: "SEND_RESULT",
          requestId: request.requestId,
          error: { category: "ACTOR_STOPPED", message: "Sender actor is stopped" },
        } as MainToWorkerMessage);
        return;
      }
      checkLeases();
      const targetAddr = resolveClusterTarget(request.to, sender.address.cluster);
      const result = request.timeoutMs !== undefined
        ? await executeWithSendPolicy({
            policy: { timeout: request.timeoutMs },
            attempt: (signal) => routeSend(sender.address, targetAddr, request.msg, request.data, signal),
            onTimeout: () => {
              if (targetAddr.node === nodeId) {
                const targetId = addressToId.get(addressKey(targetAddr));
                if (targetId) void terminateActor(targetId, "message_timeout");
              }
            },
            timeoutMessage: `Target ${targetAddr.node}/${targetAddr.actor} did not finish within ${request.timeoutMs} ms`,
          })
        : await routeSend(sender.address, targetAddr, request.msg, request.data);
      if (result.isOk) {
        channel.send({ type: "SEND_RESULT", requestId: request.requestId } as MainToWorkerMessage);
      } else {
        channel.send({ type: "SEND_RESULT", requestId: request.requestId, error: toFutureError(result) } as MainToWorkerMessage);
      }
    },
    MSG_DONE: (_actorId, msg) => {
      const { ackId } = msg as { readonly ackId: string };
      const pending = pendingMessageAcks.get(ackId);
      if (pending) {
        pendingMessageAcks.delete(ackId);
        pending.resolve(actorOk());
      }
    },
    REQUEST: async (actorId, msg, channel) => {
      const request = msg as RequestToMessage;
      const sender = actors.get(actorId);
      if (!sender || sender.terminated) {
        channel.send({
          type: "REQUEST_RESULT",
          requestId: request.requestId,
          error: { category: "ACTOR_STOPPED", message: "Sender actor is stopped" },
        } as MainToWorkerMessage);
        return;
      }
      checkLeases();
      const result = await routeRequest(sender.address, request.to, request.msg, request.data, request.timeoutMs);
      if (result.isOk) {
        channel.send({
          type: "REQUEST_RESULT",
          requestId: request.requestId,
          reply: {
            msg: result.value.msg,
            data: result.value.data,
            from: result.value.from,
          },
        } as MainToWorkerMessage);
      } else {
        channel.send({ type: "REQUEST_RESULT", requestId: request.requestId, error: toFutureError(result) } as MainToWorkerMessage);
      }
    },
    REPLY: (actorId, msg) => {
      const reply = msg as ReplyMessage;
      handleActorReply(actorId, reply.id, reply.data);
    },
    STATE_OP: (actorId, msg, channel) => {
      const op = msg as StateOpMessage;
      const state = actors.get(actorId);
      const send = (payload: {
        value?: unknown;
        keys?: readonly string[];
        error?: FutureError;
      }): void => {
        channel.send({ type: "STATE_RESULT", requestId: op.requestId, ...payload } as MainToWorkerMessage);
      };

      if (!state || state.terminated) {
        send({ error: { category: "ACTOR_STOPPED", message: "Actor is stopped" } });
        return;
      }
      if (!stateStore) {
        send({ error: { category: "STORE_UNAVAILABLE", message: "Persistence is not configured" } });
        return;
      }

      const prefix = statePrefix(state.address);
      try {
        if (op.op === "get") {
          send({ value: stateStore.get(prefix + (op.key ?? "")) });
        } else if (op.op === "set") {
          stateStore.set(prefix + (op.key ?? ""), op.value);
          send({});
        } else if (op.op === "delete") {
          stateStore.delete(prefix + (op.key ?? ""));
          send({});
        } else {
          send({ keys: stateStore.keys(prefix).map((key) => key.slice(prefix.length)) });
        }
      } catch (error) {
        send({
          error: {
            category: "DELIVERY_FAILED",
            message: error instanceof Error ? error.message : String(error),
          },
        });
      }
    },
    CAPABILITY_OP: async (actorId, msg, channel) => {
      const op = msg as CapabilityOpMessage;
      const namespace = createCapabilityNamespace(actorId);
      let capability: Capability | undefined;
      let failure: FutureError | undefined;

      if (op.op === "share") {
        const result = await namespace.share(op.capabilityId, op.to!);
        if (result.isOk) capability = result.value;
        else failure = toFutureError(result);
      } else if (op.op === "transfer") {
        const result = await namespace.transfer(op.capabilityId, op.to!);
        if (result.isErr) failure = toFutureError(result);
      } else {
        const result = await namespace.extend(op.capabilityId, op.constraints ?? {});
        if (result.isOk) capability = result.value;
        else failure = toFutureError(result);
      }

      channel.send({
        type: "CAPABILITY_RESULT",
        requestId: op.requestId,
        capability,
        error: failure,
      } as MainToWorkerMessage);
    },
  };

  function handleWorkerMessage(
    actorId: ActorId,
    msg: WorkerToMainMessage,
    channel: ReturnType<typeof createMessageChannel>,
  ): void {
    const handler = messageHandlers[msg.type];
    if (!handler) return;

    const fail = (error: string): void => {
      terminateActor(actorId, `protocol_error: ${error}`);
    };

    // Worker frames are runtime input: contain sync throws and async rejections.
    const dispatched = safeTry(() => handler(actorId, msg, channel));
    if (dispatched instanceof Promise) {
      dispatched
        .then((result) => {
          if (result.isErr) fail(result.error);
        })
        .catch(() => fail("handler rejected"));
      return;
    }
    if (dispatched.isErr) fail(dispatched.error);
  }

  // ============================================================================
  // Actor lifecycle
  // ============================================================================

  /**
   * Zero-copy SAB read shared by main-thread ActorRef.read and worker
   * ctx.read. Returns null for Tier 1 (no handle), stale epochs, and
   * non-READY boxes.
   */
  function readReadyBox(msg: Message, actorName: string | undefined): ChainableReader | null {
    if (!msg.handle) return null;
    const entry = boxEntries[msg.handle.boxIndex];
    if (!entry || entry.epoch !== msg.handle.epoch) return null;
    if (entry.state !== "READY") return null;

    // Authorization check for main-thread reader
    diagCollector.recordAuthorizationEvent(true);

    // Increment ref count and extend lease
    entry.refCount++;
    const leaseMs = actorTimeouts[actorName ?? ""] ?? defaultLeaseMs;
    entry.expiresAt = Date.now() + leaseMs;
    diagCollector.recordRefCount(msg.handle.boxIndex, entry.refCount);

    const fullBox = memoryPool.readBox(msg.handle.boxIndex);
    const knownLen = msg.handle.byteLength ?? entry.byteLength;
    const slice = knownLen > 0 ? fullBox.subarray(0, Math.min(knownLen, fullBox.length)) : fullBox;
    const textBytes = (): Uint8Array => {
      if (knownLen > 0) return slice;
      let end = slice.length;
      while (end > 0 && slice[end - 1] === 0) end--;
      return slice.subarray(0, end);
    };
    return {
      json: () => JSON.parse(sharedTextDecoder.decode(textBytes())),
      string: () => sharedTextDecoder.decode(textBytes()),
      binary: () => slice.slice(),
      cbor: () => { throw new Error("CBOR not implemented"); },
      raw: () => slice,
    };
  }

  function spawnActor(source: ActorSource, options?: ActorConfig): ActorRef {
    if (shuttingDown) {
      throw new Error("Supervisor has shut down");
    }
    const resolvedFile = isFileSource(source) ? resolve(source.file) : undefined;
    if (resolvedFile && !existsSync(resolvedFile)) {
      throw new Error(`Actor source file not found: ${resolvedFile}`);
    }

    if (!options?.internal) {
      let userActors = 0;
      for (const actor of actors.values()) {
        if (!actor.config.internal) userActors++;
      }
      if (userActors >= maxActors) {
        throw new Error(`Max actors limit reached: ${maxActors}`);
      }
    }

    bindCluster(options?.cluster);

    const actorId = generateId("actor");
    const numericId = ++actorNumCounter;
    const address = registerAddress(actorId, options);
    registerCapabilities(actorId, options?.capabilities);
    const worker = new Worker(workerPath, {
      workerData: { sab: memoryPool.sab, slotSab },
      execArgv: sanitizeNodeExecArgv(process.execArgv),
      resourceLimits: {
        maxOldGenerationSizeMb: config.resourceLimits?.maxOldGenerationSizeMb ?? 128,
        maxYoungGenerationSizeMb: config.resourceLimits?.maxYoungGenerationSizeMb ?? 8,
        ...(config.resourceLimits?.codeRangeSizeMb !== undefined
          ? { codeRangeSizeMb: config.resourceLimits.codeRangeSizeMb }
          : {}),
      },
    });
    const channel = createMessageChannel(worker);
    actorChannels.set(actorId, channel);

    // Send INIT
    const callbackSource = resolvedFile
      ? undefined
      : typeof source === "string"
        ? source
        : (source as ActorCallback).toString();
    channel.send({
      type: "INIT",
      ...(resolvedFile
        ? { file: resolvedFile }
        : { callback: callbackSource }),
      config: {
        // Resolve boxSize to bytes — workers must not re-parse the raw config
        // (Number("1mb") === NaN silently breaks box offsets)
        memory: { poolSize: memoryConfig.poolSize, boxSize: memoryPool.boxSize },
        timeouts: config.timeouts ?? { defaultLeaseMs: 5000 },
        ...(options?.internal ? { dataCache: dataCachePolicy ?? {} } : {}),
      },
      actorId,
      actorNumId: numericId,
      address,
      cluster: options?.cluster?.name,
      dataActor: options?.internal ? undefined : ensureDataActor()?.address,
    } as MainToWorkerMessage);

    // Listen for all worker messages
    channel.onMessage((msg) => handleWorkerMessage(actorId, msg, channel));

    const state: InternalActorState = {
      id: actorId,
      numericId,
      address,
      worker,
      config: options ?? {},
      createdAt: Date.now(),
      started: false,
      heartbeats: 0,
      lastHeartbeatAt: Date.now(),
      messagesSent: 0,
      subscribers: new Set(),
      startListeners: new Set(),
      exitListeners: new Set(),
      errorListeners: new Set(),
      linkedActors: new Set(),
      monitoredActors: new Set(),
      terminated: false,
    };
    actors.set(actorId, state);
    inboxes.set(actorId, []);

    // Clean up actor if worker crashes
    worker.on("exit", (code) => {
      if (!state.terminated) terminateActor(actorId, `worker_exit_code_${code}`);
    });
    worker.on("error", (err: unknown) => {
      if (!state.terminated) {
        const message = err instanceof Error ? err.message : String(err);
        emitActorError(state, message);
        terminateActor(actorId, `worker_error: ${message}`);
      }
    });

    diagCollector.recordActorStart(actorId);

    return createActorRef({
      id: actorId,
      address,
      deliverMessage: (msg, data) => {
        checkLeases();
        const from: ActorAddress = address.cluster
          ? { cluster: address.cluster, node: nodeId, actor: MAIN_THREAD }
          : MAIN_THREAD_ADDRESS;
        return deliverToActor(actorId, { msg, data, from });
      },
      deliverMessageWithPolicy: (msg, data, policy: SendPolicy) => {
        checkLeases();
        const from: ActorAddress = address.cluster
          ? { cluster: address.cluster, node: nodeId, actor: MAIN_THREAD }
          : MAIN_THREAD_ADDRESS;
        return executeWithSendPolicy({
          policy,
          attempt: (signal) =>
            policy.timeout !== undefined
              ? deliverToActorWithCompletion(actorId, { msg, data, from }, signal)
              : deliverToActor(actorId, { msg, data, from }),
          onTimeout: () => terminateActor(actorId, "message_timeout"),
          timeoutMessage: `Actor ${address.actor} did not finish processing within ${policy.timeout} ms`,
        });
      },
      subscribeEvent: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void): (() => void) => {
        if (state.terminated) return () => {};
        if (event === "msg") {
          const handler = fn as (payload: Message) => void;
          state.subscribers.add(handler);
          return () => state.subscribers.delete(handler);
        }
        if (event === "start") {
          const handler = fn as (payload: ActorStartEvent) => void;
          state.startListeners.add(handler);
          if (state.started) {
            const snapshot: ActorStartEvent = { id: actorId, address, startedAt: state.startedAt ?? state.createdAt };
            queueMicrotask(() => {
              if (!state.terminated && state.startListeners.has(handler)) handler(snapshot);
            });
          }
          return () => state.startListeners.delete(handler);
        }
        if (event === "exit") {
          const handler = fn as (payload: ActorExitEvent) => void;
          state.exitListeners.add(handler);
          return () => state.exitListeners.delete(handler);
        }
        if (event === "error") {
          const handler = fn as (payload: ActorErrorEvent) => void;
          state.errorListeners.add(handler);
          return () => state.errorListeners.delete(handler);
        }
        return () => {};
      },
      stopActor: () => terminateActor(actorId),
      readFromBox: (msg: Message): ChainableReader | null => {
        return readReadyBox(msg, state.config.name);
      },
      releaseBox: (handle: Lock) => {
        const entry = boxEntries[handle.boxIndex];
        if (!entry || entry.epoch !== handle.epoch) return;
        entry.refCount = Math.max(0, entry.refCount - 1);
        diagCollector.recordRefCount(handle.boxIndex, entry.refCount);
        if (entry.refCount <= 0) {
          resetBoxEntry(handle.boxIndex);
          serveWriteQueue();
        }
      },
      getDiagnostics: () => getActorDiagnostics(actorId),
      linkTo: (other) => handleLink(actorId, toAddress(other)),
      monitor: (other) => handleMonitor(actorId, toAddress(other)),
    });
  }

  function spawnPooledActor(source: ActorSource, options: ActorConfig): ActorRef {
    if (shuttingDown) {
      throw new Error("Supervisor has shut down");
    }
    if (!options.pool) {
      return spawnActor(source, options);
    }
    const poolConfig = resolvePoolConfig(options.pool);
    let userActors = 0;
    for (const actor of actors.values()) {
      if (!actor.config.internal) userActors++;
    }
    if (userActors + poolConfig.size > maxActors) {
      throw new Error(`Max actors limit reached: ${maxActors} (requested pool size ${poolConfig.size})`);
    }

    bindCluster(options.cluster);

    const poolId = generateId("actor-pool");
    const actorName = options.name ?? poolId;
    const address: ActorAddress = options.cluster
      ? { cluster: options.cluster.name, node: nodeId, actor: actorName }
      : { node: nodeId, actor: actorName };
    const addrKey = addressKey(address);
    if (addressToId.has(addrKey) || pooledDeliverers.has(addrKey)) {
      throw new Error(`Actor name already in use: ${actorName}`);
    }

    const defaultFrom: ActorAddress = address.cluster
      ? { cluster: address.cluster, node: nodeId, actor: MAIN_THREAD }
      : MAIN_THREAD_ADDRESS;
    const { pool: _pool, name: _name, ...slotOptions } = options;

    const runner = createPoolRunner<Message, ActorStartEvent, ActorExitEvent, ActorErrorEvent>({
      config: poolConfig,
      closedCategory: "ACTOR_STOPPED",
      closedMessage: `Actor pool ${actorName} is stopped`,
      spawnSlot: (): PoolSlotHandle<Message, ActorStartEvent, ActorExitEvent, ActorErrorEvent> => {
        const slot = spawnActor(source, slotOptions);
        return {
          runJob: (msg, data, timeoutMs, fromOverride) => {
            checkLeases();
            const from = (fromOverride as ActorAddress | undefined) ?? defaultFrom;
            if (timeoutMs === undefined) {
              return deliverToActorWithCompletion(slot.id, { msg, data, from });
            }
            return executeWithSendPolicy({
              policy: { timeout: timeoutMs },
              attempt: (signal) => deliverToActorWithCompletion(slot.id, { msg, data, from }, signal),
              onTimeout: () => terminateActor(slot.id, "message_timeout"),
              timeoutMessage: `Actor ${actorName} did not finish processing within ${timeoutMs} ms`,
            });
          },
          onMsg: (fn) => slot.on("msg", fn),
          onStart: (fn) => slot.on("start", (ev) => fn({ ...ev, id: poolId, address })),
          onExit: (fn) => slot.on("exit", fn),
          onError: (fn) => slot.on("error", (ev) => fn({ ...ev, id: poolId, address })),
          stop: () => terminateActor(slot.id, "shutdown"),
        };
      },
      makeExitEvent: (reason) => ({ id: poolId, address, reason, exitedAt: Date.now() }),
    });

    pooledDeliverers.set(addrKey, (msg, data, from) => runner.dispatch(msg, data, undefined, from));

    const stopPool = async (): Promise<void> => {
      pooledDeliverers.delete(addrKey);
      pooledStops.delete(addrKey);
      await runner.stop();
    };
    pooledStops.set(addrKey, stopPool);

    const read = (msg: Message): ChainableReader | null => readReadyBox(msg, options.name);
    const release = (handle: Lock): void => {
      const entry = boxEntries[handle.boxIndex];
      if (!entry || entry.epoch !== handle.epoch) return;
      entry.refCount = Math.max(0, entry.refCount - 1);
      diagCollector.recordRefCount(handle.boxIndex, entry.refCount);
      if (entry.refCount <= 0) {
        resetBoxEntry(handle.boxIndex);
        serveWriteQueue();
      }
    };
    const use = <R>(msg: Message, fn: (reader: ChainableReader) => R): FutureResult<R> =>
      useSharedBox({ msg, read, release, fn });

    return Object.freeze({
      id: poolId,
      address,
      receive: runner.receive,
      on: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void) =>
        runner.on(event, fn as (payload: unknown) => void),
      stats: runner.stats,
      stop: stopPool,
      read,
      release,
      use,
      getDiagnostics: () => actorFail<ActorDiagnostics>("INVALID_INPUT", "Use actor.stats() for pooled actor metrics"),
      link: () => {},
      monitor: () => {},
    });
  }

  function terminateActor(target: ActorId | ActorAddress, reason?: string): Promise<void> {
    const actorId = resolveTargetId(target);
    if (actorId === undefined) return Promise.resolve();
    const state = actors.get(actorId);
    if (!state || state.terminated) return Promise.resolve();

    state.terminated = true;
    state.terminationReason = reason;

    // Terminate linked actors (bi-directional)
    for (const linkedId of state.linkedActors) {
      if (linkedId !== actorId) terminateActor(linkedId, "linked_actor_died");
    }

    // Notify monitors
    for (const [, monitorState] of actors) {
      if (monitorState.monitoredActors.has(actorId) && !monitorState.terminated) {
        for (const fn of monitorState.subscribers) {
          fn({ msg: "DOWN", data: { address: state.address, reason: reason ?? "terminated" }, from: SYSTEM_ADDRESS });
        }
      }
    }

    // Force-release all boxes where this actor is writer or reader (including mid-fast-write crashes)
    for (let i = 0; i < memoryConfig.poolSize; i++) {
      if (
        Atomics.load(slotView, i * 3) === 1
        && Atomics.load(slotView, i * 3 + 2) === state.numericId
        && Atomics.compareExchange(slotView, i * 3, 1, 2) === 1
      ) {
        resetBoxEntry(i);
        continue;
      }
      const entry = boxEntries[i]!;
      if (entry.writer === actorId) {
        resetBoxEntry(i);
      }
      if (entry.readers.has(actorId)) {
        entry.readers.delete(actorId);
        entry.refCount = Math.max(0, entry.refCount - 1);
        if (entry.refCount <= 0 && entry.state === "READY") {
          resetBoxEntry(i);
        }
      }
    }

    // Clear inbox
    inboxes.delete(actorId);

    // Free the address for respawn (group restart re-registers the same name)
    const addrKey = addressKey(state.address);
    if (addressToId.get(addrKey) === actorId) addressToId.delete(addrKey);

    // Clear write queue requests for this actor
    const remaining = writeQueue.filter((req) => req.actorId !== actorId);
    writeQueue.length = 0;
    writeQueue.push(...remaining);

    serveWriteQueue();

    // Kill the worker and dispose its message channel. Worker-owned tasks die with it.
    const channel = actorChannels.get(actorId);
    actorChannels.delete(actorId);
    channel?.dispose();
    let terminationPromise: Promise<void> = Promise.resolve();
    if (state.worker) {
      state.worker.unref();
      const term = Promise.resolve(state.worker.terminate())
        .then(() => undefined)
        .catch(() => undefined)
        .finally(() => pendingTerminations.delete(term));
      pendingTerminations.add(term);
      terminationPromise = term;
    }

    // Fail pending requests that involve this actor (no hang, no leak)
    for (const [requestId, pending] of [...outboundRequests]) {
      if (addressKey(pending.target) === addressKey(state.address)) {
        clearTimeout(pending.timer);
        outboundRequests.delete(requestId);
        pending.resolve(actorFail<Message>("ACTOR_STOPPED", `Target actor stopped: ${state.address.actor}`));
      }
    }
    for (const [requestId, pending] of [...inboundRequests]) {
      if (pending.targetId === actorId) {
        pending.fail({ category: "ACTOR_STOPPED", message: "Target actor stopped" });
        inboundRequests.delete(requestId);
      }
    }
    for (const [ackId, pending] of [...pendingMessageAcks]) {
      if (pending.actorId === actorId) {
        pendingMessageAcks.delete(ackId);
        pending.resolve(actorErr("ACTOR_STOPPED", `Actor stopped: ${state.address.actor}`));
      }
    }

    // Drop this actor's capability holdings; free orphaned records.
    const heldCapabilities = capabilityHolders.get(actorId);
    if (heldCapabilities) {
      capabilityHolders.delete(actorId);
      for (const id of heldCapabilities) {
        const stillHeld = [...capabilityHolders.values()].some((set) => set.has(id));
        if (!stillHeld) capabilityRecords.delete(id);
      }
    }

    diagCollector.recordActorTermination(actorId, reason);
    diagCollector.recordProcessLifetime(actorId, Date.now() - state.createdAt);

    const exitEvent: ActorExitEvent = {
      id: actorId,
      address: state.address,
      reason: reason ?? "stopped",
      exitedAt: Date.now(),
    };
    for (const fn of [...state.exitListeners]) fn(exitEvent);
    for (const fn of [...supervisorExitListeners]) fn(exitEvent);
    state.subscribers.clear();
    state.startListeners.clear();
    state.exitListeners.clear();
    state.errorListeners.clear();

    actors.delete(actorId);

    // Notify group manager
    if (!shuttingDown && reason !== undefined && reason !== "shutdown") {
      groupManager.handleActorFailure(actorId, reason).catch(() => {});
    }

    return terminationPromise;
  }

  // ============================================================================
  // Group manager
  // ============================================================================

  // Bind the supervisor-level cluster immediately so the node identity and
  // listener exist even before the first actor spawns.
  bindCluster(config.cluster);

  const groupManager = createGroupManager({ spawnActor, terminateActor });

  const rootGroupState = groupManager.createGroup({
    strategy: config.strategy ?? "one-for-one",
    retry: config.retry,
  });

  // ============================================================================
  // Groups
  // ============================================================================

  function createGroup(groupConfig: ActorGroupConfig): ActorGroup {
    const groupState = groupManager.createGroup(groupConfig);

    const read = (msg: Message): ChainableReader | null => {
      if (!msg.handle) return null;
      const entry = boxEntries[msg.handle.boxIndex];
      if (!entry || entry.epoch !== msg.handle.epoch) return null;
      if (entry.state !== "READY") return null;
      entry.refCount++;
      const leaseMs = defaultLeaseMs;
      entry.expiresAt = Date.now() + leaseMs;
      const raw = memoryPool.readBox(msg.handle.boxIndex);
      const decoder = new TextDecoder();
      const stripNulls = (bytes: Uint8Array): Uint8Array => {
        let end = bytes.length;
        while (end > 0 && bytes[end - 1] === 0) end--;
        return bytes.subarray(0, end);
      };
      return {
        json: () => JSON.parse(decoder.decode(stripNulls(raw))),
        string: () => decoder.decode(stripNulls(raw)),
        binary: () => new Uint8Array(raw),
        cbor: () => { throw new Error("CBOR not implemented"); },
        raw: () => new Uint8Array(raw),
      };
    };

    const release = (handle: Lock): void => {
      const entry = boxEntries[handle.boxIndex];
      if (!entry || entry.epoch !== handle.epoch) return;
      entry.refCount = Math.max(0, entry.refCount - 1);
      if (entry.refCount <= 0) {
        resetBoxEntry(handle.boxIndex);
        serveWriteQueue();
      }
    };

    const use = <R>(msg: Message, fn: (reader: ChainableReader) => R): FutureResult<R> =>
      useSharedBox({ msg, read, release, fn });

    const groupPooledStops = new Set<() => Promise<void>>();

    return {
      id: groupState.id,
      spawn: (source, options) => {
        const resolved: ActorConfig = {
          ...options,
          cluster: options?.cluster ?? groupConfig.cluster ?? config.cluster,
        };
        if (resolved.pool) {
          const pooled = spawnPooledActor(source, resolved);
          groupPooledStops.add(pooled.stop);
          return pooled;
        }
        const actor = spawnActor(source, resolved);
        groupManager.registerActor(groupState.id, actor.id, source, resolved);
        return actor;
      },
      stopAll: () => {
        for (const stopPool of [...groupPooledStops]) {
          void stopPool();
        }
        groupPooledStops.clear();
        for (const actorId of [...groupState.actorIds]) terminateActor(actorId);
        groupManager.destroyGroup(groupState.id);
      },
      read,
      release,
      use,
    };
  }

  // ============================================================================
  // Diagnostics
  // ============================================================================

  function getActorDiagnostics(actorId: ActorId): FutureResult<ActorDiagnostics> {
    const state = actors.get(actorId);
    if (!state) return actorFail<ActorDiagnostics>("UNKNOWN_ADDRESS", `Actor not found: ${actorId}`);
    return Ok(diagCollector.buildActorDiagnostics(actorId, state)) as FutureResult<ActorDiagnostics>;
  }

  function getSupervisorDiagnostics(): FutureResult<SupervisorDiagnostics> {
    const actorDiagnostics: ActorDiagnostics[] = [];
    for (const [actorId, state] of actors) {
      actorDiagnostics.push(diagCollector.buildActorDiagnostics(actorId, state));
    }

    let boxesInUse = 0;
    for (let i = 0; i < memoryConfig.poolSize; i++) {
      if (boxEntries[i]!.state !== "FREE") boxesInUse++;
    }

    return Ok(diagCollector.buildSupervisorDiagnostics({
      activeActors: actors.size,
      totalSpawned: idCounter,
      totalTerminated: idCounter - actors.size,
      poolSize: memoryConfig.poolSize,
      boxesInUse,
      actors: actorDiagnostics,
    })) as FutureResult<SupervisorDiagnostics>;
  }

  // ============================================================================
  // Supervisor object
  // ============================================================================

  const supervisorRead = (msg: Message): ChainableReader | null => readReadyBox(msg, undefined);
  const supervisorRelease = (handle: Lock): void => {
    const entry = boxEntries[handle.boxIndex];
    if (!entry || entry.epoch !== handle.epoch) return;
    entry.refCount = Math.max(0, entry.refCount - 1);
    diagCollector.recordRefCount(handle.boxIndex, entry.refCount);
    if (entry.refCount <= 0) {
      resetBoxEntry(handle.boxIndex);
      serveWriteQueue();
    }
  };

  function supervisorSend(target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
  function supervisorSend(msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  async function supervisorSend(
    first: ActorTarget | string,
    second: unknown,
    third?: unknown,
    fourth?: SendPolicy,
  ): Promise<FutureResult<void>> {
    checkLeases();
    let targetInput: ActorTarget | undefined;
    let msg: string;
    let data: unknown;
    let policy: SendPolicy | undefined;

    if (isActorTarget(first)) {
      targetInput = first;
      msg = String(second);
      data = third;
      policy = fourth;
    } else {
      const options = third as SendOptions | undefined;
      if (!options?.to) {
        return actorErr("INVALID_INPUT", "send() requires a target actor or options.to");
      }
      targetInput = options.to;
      msg = first;
      data = second;
      policy = options;
    }

    const target = resolveClusterTarget(toAddress(targetInput), config.cluster?.name);
    const from: ActorAddress = target.cluster
      ? { cluster: target.cluster, node: nodeId, actor: MAIN_THREAD }
      : MAIN_THREAD_ADDRESS;
    if (!policy || !hasSendPolicy(policy)) {
      return routeSend(from, target, msg, data);
    }
    return executeWithSendPolicy({
      policy,
      attempt: (signal) => routeSend(from, target, msg, data, policy.timeout !== undefined ? signal : undefined),
      onTimeout: () => {
        if (target.node === nodeId) {
          const targetId = addressToId.get(addressKey(target));
          if (targetId) void terminateActor(targetId, "message_timeout");
        }
      },
      timeoutMessage: `Target ${target.node}/${target.actor} did not finish within ${policy.timeout} ms`,
    });
  }

  function supervisorFanOut(targets: readonly ActorTarget[], msg: string, data?: unknown, options?: FanOutPolicy): Promise<FanOutReport>;
  function supervisorFanOut(msg: string, data: unknown, options: FanOutOptions): Promise<FanOutReport>;
  function supervisorFanOut(
    first: readonly ActorTarget[] | string,
    second: unknown,
    third?: unknown,
    fourth?: FanOutPolicy,
  ): Promise<FanOutReport> {
    const isTargetsFirst = Array.isArray(first);
    const msg = isTargetsFirst ? String(second) : (first as string);
    const data = isTargetsFirst ? third : second;
    const options: FanOutOptions = isTargetsFirst
      ? { ...(fourth ?? {}), to: first }
      : (third as FanOutOptions);

    return runFanOut({
      data,
      options,
      send: (target, payload) => {
        checkLeases();
        const targetAddress = resolveClusterTarget(toAddress(target), config.cluster?.name);
        const from: ActorAddress = targetAddress.cluster
          ? { cluster: targetAddress.cluster, node: nodeId, actor: MAIN_THREAD }
          : MAIN_THREAD_ADDRESS;
        return routeSend(from, targetAddress, msg, payload);
      },
    });
  }

  return Object.freeze({
    id,
    node: nodeId,
    spawn: (source: ActorSource, options?: ActorConfig) => {
      const resolved: ActorConfig = { ...options, cluster: options?.cluster ?? config.cluster };
      if (resolved.pool) {
        return spawnPooledActor(source, resolved);
      }
      const actor = spawnActor(source, resolved);
      groupManager.registerActor(rootGroupState.id, actor.id, source, resolved);
      return actor;
    },
    send: supervisorSend,
    data: createDataNamespace(MAIN_DATA_ADDRESS),
    fanOut: supervisorFanOut,
    use: <R>(msg: Message, fn: (reader: ChainableReader) => R): FutureResult<R> =>
      useSharedBox({ msg, read: supervisorRead, release: supervisorRelease, fn }),
    createGroup,
    stop: (target: ActorId | ActorAddress | ActorRef) => {
      if (typeof target === "object" && "address" in target) {
        const key = addressKey(target.address);
        const stopPool = pooledStops.get(key);
        if (stopPool) {
          void stopPool();
          return;
        }
        terminateActor(target.address);
      } else {
        const key = typeof target === "object" ? addressKey(target) : undefined;
        const stopPool = key ? pooledStops.get(key) : undefined;
        if (stopPool) {
          void stopPool();
          return;
        }
        terminateActor(target);
      }
    },
    shutdown: async () => {
      shuttingDown = true;
      groupManager.destroyAll();
      await Promise.all([...pooledStops.values()].map((stopFn) => stopFn().catch(() => {})));
      pooledStops.clear();
      pooledDeliverers.clear();
      for (const [actorId] of [...actors]) {
        terminateActor(actorId, "shutdown");
      }
      await Promise.all([...pendingTerminations]);
      for (const pending of outboundRequests.values()) {
        clearTimeout(pending.timer);
        pending.resolve(actorFail<Message>("ACTOR_STOPPED", "Supervisor shut down"));
      }
      outboundRequests.clear();
      for (const pending of inboundRequests.values()) {
        pending.fail({ category: "ACTOR_STOPPED", message: "Supervisor shut down" });
      }
      inboundRequests.clear();
      await resourceManager.releaseAll();
      pubSub.clear();
      supervisorStartListeners.clear();
      supervisorExitListeners.clear();
      supervisorErrorListeners.clear();
      for (const cluster of boundClusters.values()) await cluster.release();
      boundClusters.clear();
    },
    on: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void): (() => void) => {
      if (event === "msg") {
        return pubSub.subscribe(fn as (msg: unknown) => void);
      }
      if (event === "start") {
        const handler = fn as (payload: ActorStartEvent) => void;
        supervisorStartListeners.add(handler);
        return () => supervisorStartListeners.delete(handler);
      }
      if (event === "exit") {
        const handler = fn as (payload: ActorExitEvent) => void;
        supervisorExitListeners.add(handler);
        return () => supervisorExitListeners.delete(handler);
      }
      if (event === "error") {
        const handler = fn as (payload: ActorErrorEvent) => void;
        supervisorErrorListeners.add(handler);
        return () => supervisorErrorListeners.delete(handler);
      }
      return () => {};
    },
    getDiagnostics: getSupervisorDiagnostics,
  });
}
