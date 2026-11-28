import { Worker } from "node:worker_threads";
import { randomUUID } from "node:crypto";
import { Ok, Err, safeTry, superPromise } from "slang-ts";
import type { Result } from "slang-ts";
import type { Executor, SuperPromise, SuperPromiseOptions } from "slang-ts";
import { createMemoryPool } from "./memory-pool";
import { createPubSub, createMessageChannel } from "./pubsub";
import { createResourceManager } from "./resource-manager";
import { createActorRef } from "./actor";
import { createGroupManager } from "./group-manager";
import { createDiagnosticsCollector } from "./diagnostics";
import { createFormatUtils } from "./fmt-utils";
import { match } from "./match-msg";
import { watchTaskSettlement } from "./task-notify";
import { actorErr, actorFail, actorOk, describeActorError } from "./errors";
import { DEFAULT_REQUEST_TIMEOUT_MS, clampRequestTimeout } from "./envelope";
import { runFanOut } from "./fan-out";
import { capabilityMatches, capabilityUsable, extendCapability } from "./capability";
import { createDataCache } from "./data-cache";
import type {
  ActorAddress,
  ActorCallback,
  ActorConfig,
  ActorContext,
  ActorDiagnostics,
  ActorError,
  ActorErrorCode,
  ActorGroup,
  ActorGroupConfig,
  ActorId,
  ActorMode,
  ActorRef,
  ActorSelf,
  ActorSendResult,
  BoxEntry,
  Capability,
  CapabilityConstraints,
  CapabilityNamespace,
  CapabilityOpMessage,
  ChildMessage,
  ChainableReader,
  CommitMessage,
  ClusterGroup,
  ClusterRuntime,
  DataNamespace,
  DataOptions,
  DataRef,
  FanOutOptions,
  StateNamespace,
  StateOpMessage,
  WorkerErrorMessage,
  WorkerSendMessage,
  WriteRequestMessage,
  FanOutReport,
  FmtType,
  InboxEntry,
  InternalActorState,
  LinkMessage,
  Lock,
  MainToWorkerMessage,
  Message,
  MonitorMessage,
  RemoteEnvelope,
  ReleaseMessage,
  ReplyMessage,
  RequestOptions,
  RequestToMessage,
  ResourceRequestMessage,
  SendToMessage,
  SpawnChildMessage,
  TerminateChildMessage,
  ShareConfig,
  Supervisor,
  SupervisorConfig,
  SupervisorDiagnostics,
  WorkerSpawnPayload,
  WorkerToMainMessage,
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
  readonly data: Uint8Array;
  readonly share: ShareConfig;
  readonly resolve: (lock: Lock) => void;
  readonly reject: (error: Error) => void;
  readonly enqueuedAt: number;
};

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
  const maxActors = config.maxActors ?? 100;
  const memoryConfig = config.memory ?? { poolSize: 8, boxSize: "1mb" };
  const memoryPool = createMemoryPool({ poolSize: memoryConfig.poolSize, boxSize: memoryConfig.boxSize });
  const resourceManager = createResourceManager(config.resources);
  const pubSub = createPubSub();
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

  // Bounded JSON data cache served by this node (Phase 8).
  const dataCachePolicy = config.cluster?.config.policies?.dataCache;
  const dataCache = createDataCache({
    maxEntries: dataCachePolicy?.maxEntries,
    ttlMs: dataCachePolicy?.ttlMs,
    maxBytes: dataCachePolicy?.maxBytes,
  });
  let dataActorRef: ActorRef | undefined;
  const stateStore = config.store;

  function statePrefix(address: ActorAddress): string {
    return `actor/${encodeURIComponent(address.cluster ?? "")}/${encodeURIComponent(address.node)}/${encodeURIComponent(address.actor)}/`;
  }

  function createStateNamespace(address: ActorAddress): StateNamespace {
    const prefix = statePrefix(address);
    const unavailable = <T>(): Result<T, ActorErrorCode> =>
      actorFail<T>("store_unavailable", "persistence is not configured (SupervisorConfig.store)");
    const message = (error: unknown): string => (error instanceof Error ? error.message : String(error));

    return Object.freeze({
      get: async (key: string) => {
        if (!stateStore) return unavailable<unknown>();
        try { return Ok(stateStore.get(prefix + key)); } catch (error) { return actorFail("delivery_failed", message(error)); }
      },
      set: async (key: string, value: unknown) => {
        if (!stateStore) return unavailable<void>();
        try { stateStore.set(prefix + key, value); return Ok(undefined); } catch (error) { return actorFail<void>("delivery_failed", message(error)); }
      },
      delete: async (key: string) => {
        if (!stateStore) return unavailable<void>();
        try { stateStore.delete(prefix + key); return Ok(undefined); } catch (error) { return actorFail<void>("delivery_failed", message(error)); }
      },
      keys: async () => {
        if (!stateStore) return unavailable<readonly string[]>();
        try {
          const keys = stateStore.keys(prefix).map((key) => key.slice(prefix.length));
          return Ok(keys);
        } catch (error) {
          return actorFail<readonly string[]>("delivery_failed", message(error));
        }
      },
    });
  }

  const bootstrapExtension = import.meta.url.endsWith(".ts") ? "ts" : "js";
  const workerPath = new URL(`./worker-bootstrap.${bootstrapExtension}`, import.meta.url).pathname;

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
    readonly resolve: (result: Result<Message, ActorErrorCode>) => void;
    readonly timer: ReturnType<typeof setTimeout>;
  };
  type PendingInboundRequest = {
    readonly targetId: ActorId;
    readonly reply: (data?: unknown) => void;
    readonly fail: (error: ActorError) => void;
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

  function resolveCapabilityTarget(target: ActorRef | ActorAddress): Result<ActorId, ActorErrorCode> {
    const address = toAddress(target);
    if (address.node !== nodeId) {
      return actorFail<ActorId>("cluster_mismatch", "capabilities are local to a supervisor");
    }
    const targetId = addressToId.get(addressKey(address));
    if (!targetId) {
      return actorFail<ActorId>("unknown_address", `Unknown actor address: ${address.node}/${address.actor}`);
    }
    return Ok(targetId);
  }

  /** Hidden local actor that serves this node's data cache over messages. */
  function ensureDataActor(): ActorRef | undefined {
    if (!config.cluster) return undefined;
    if (dataActorRef) return dataActorRef;

    const callback: ActorCallback = (_self, msg, ctx) => {
      match(msg as Message, {
        __data_put: (m) => {
          const payload = m.data as { key?: unknown; value?: unknown; ttlMs?: unknown };
          if (typeof payload?.key !== "string") {
            ctx.reply(m, { ok: false, error: "data put requires a key" });
            return;
          }
          const result = dataCache.put(
            payload.key,
            payload.value,
            typeof payload.ttlMs === "number" ? payload.ttlMs : undefined,
          );
          ctx.reply(m, result.ok ? { ok: true } : { ok: false, error: result.error });
        },
        __data_get: (m) => {
          const key = (m.data as { key?: unknown })?.key;
          if (typeof key !== "string") {
            ctx.reply(m, { found: false });
            return;
          }
          const result = dataCache.get(key);
          ctx.reply(m, result.found ? { found: true, value: result.value } : { found: false });
        },
        __data_delete: (m) => {
          const key = (m.data as { key?: unknown })?.key;
          ctx.reply(m, { deleted: typeof key === "string" ? dataCache.delete(key) : false });
        },
        _: (m) => ctx.reply(m, { ok: false, error: `unknown data op: ${m.msg}` }),
      });
    };

    const spawned = safeTry(() =>
      spawnActor(callback, { mode: "local", cluster: config.cluster, internal: true }),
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
        if (!target) return actorFail<DataRef>("cluster_mismatch", "data requires a cluster-bound supervisor and actor");
        const { actor } = target;
        const key = randomUUID();
        const result = await routeRequest(
          from,
          { cluster: from.cluster!, node: nodeId, actor: actor.id },
          "__data_put",
          { key, value, ttlMs: options?.ttlMs },
          { timeoutMs: 5000 },
        );
        if (result.isErr) return actorFail<DataRef>(result.error, errorDetail(result));

        const reply = result.value.data as { ok?: boolean; error?: string };
        if (!reply?.ok) return actorFail<DataRef>("delivery_failed", reply?.error ?? "data put failed");
        return Ok({ cluster: from.cluster!, node: nodeId, actor: actor.id, key });
      },
      get: async (ref: DataRef) => {
        if (!config.cluster || ref.cluster !== config.cluster.name) {
          return actorFail<unknown>("cluster_mismatch", "data ref is not for this cluster");
        }
        const result = await routeRequest(
          from,
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_get",
          { key: ref.key },
          { timeoutMs: 5000 },
        );
        if (result.isErr) return actorFail<unknown>(result.error, errorDetail(result));

        const reply = result.value.data as { found?: boolean; value?: unknown };
        if (!reply?.found) return actorFail<unknown>("data_not_found", `data key not found: ${ref.key}`);
        return Ok(reply.value);
      },
      delete: async (ref: DataRef) => {
        if (!config.cluster || ref.cluster !== config.cluster.name) {
          return actorFail<void>("cluster_mismatch", "data ref is not for this cluster");
        }
        const result = await routeRequest(
          from,
          { cluster: ref.cluster, node: ref.node, actor: ref.actor },
          "__data_delete",
          { key: ref.key },
          { timeoutMs: 5000 },
        );
        if (result.isErr) return actorFail<void>(result.error, errorDetail(result));

        const reply = result.value.data as { deleted?: boolean };
        if (!reply?.deleted) return actorFail<void>("data_not_found", `data key not found: ${ref.key}`);
        return Ok(undefined);
      },
    });
  }

  function createCapabilityNamespace(actorId: ActorId): CapabilityNamespace {
    return Object.freeze({
      share: async (ref: Capability | string, to: ActorRef | ActorAddress) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<Capability>("auth_failed", "capability not held");
        if (!record.cap.shareable) return actorFail<Capability>("auth_failed", "capability is not shareable");
        const target = resolveCapabilityTarget(to);
        if (target.isErr) return actorFail<Capability>(target.error, errorDetail(target));
        const held = capabilityHolders.get(target.value) ?? new Set<string>();
        held.add(record.cap.id);
        capabilityHolders.set(target.value, held);
        return Ok(record.cap);
      },
      transfer: async (ref: Capability | string, to: ActorRef | ActorAddress) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<void>("auth_failed", "capability not held");
        if (!record.cap.transferable) return actorFail<void>("auth_failed", "capability is not transferable");
        const target = resolveCapabilityTarget(to);
        if (target.isErr) return actorFail<void>(target.error, errorDetail(target));

        const senderHeld = capabilityHolders.get(actorId);
        senderHeld?.delete(record.cap.id);
        if (senderHeld && senderHeld.size === 0) capabilityHolders.delete(actorId);
        const held = capabilityHolders.get(target.value) ?? new Set<string>();
        held.add(record.cap.id);
        capabilityHolders.set(target.value, held);
        return Ok(undefined);
      },
      extend: async (ref: Capability | string, constraints: CapabilityConstraints) => {
        const record = heldCapability(actorId, ref);
        if (!record) return actorFail<Capability>("auth_failed", "capability not held");

        if (
          constraints.maxUses !== undefined
          && (!Number.isInteger(constraints.maxUses) || constraints.maxUses < 1)
        ) {
          return actorFail<Capability>("auth_failed", "maxUses must be a positive integer");
        }

        let derived: Capability;
        try {
          derived = extendCapability(record.cap, constraints);
        } catch (error) {
          return actorFail<Capability>("auth_failed", error instanceof Error ? error.message : String(error));
        }

        // Debit the source budget so source + derived can never exceed what
        // the source had left.
        if (record.remaining !== undefined) {
          const budget = record.remaining;
          if (budget <= 0) return actorFail<Capability>("auth_failed", "capability has no uses remaining");
          const maxUses = Math.min(constraints.maxUses ?? budget, budget);
          derived = Object.freeze({ ...derived, maxUses });
          record.remaining = budget - maxUses;
        }

        capabilityRecords.set(derived.id, { cap: derived, remaining: derived.maxUses });
        const held = capabilityHolders.get(actorId) ?? new Set<string>();
        held.add(derived.id);
        capabilityHolders.set(actorId, held);
        return Ok(derived);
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
    entry.state = "FREE";
    entry.from = "";
    entry.msg = "";
    entry.type = "json";
    entry.share = "owner";
    entry.refCount = 0;
    entry.expiresAt = 0;
    entry.writer = null;
    entry.readers.clear();
    entry.epoch++;
  }

  // ============================================================================
  // Write queue service
  // ============================================================================

  function serveWriteQueue(): void {
    while (writeQueue.length > 0) {
      const freeIndex = boxEntries.findIndex((e) => e.state === "FREE");
      if (freeIndex === -1) break;

      const req = writeQueue.shift()!;
      const actorState = actors.get(req.actorId);
      if (!actorState || actorState.terminated) continue;

      const entry = boxEntries[freeIndex]!;
      entry.state = "WRITING";
      entry.from = req.actorId;
      entry.msg = req.msg;
      entry.type = req.fmt;
      entry.share = req.share;
      entry.writer = req.actorId;
      entry.epoch++;

      const leaseMs = actorTimeouts[actorState.config.name ?? ""] ?? defaultLeaseMs;
      entry.expiresAt = Date.now() + leaseMs;

      diagCollector.recordWriteQueueWait(Date.now() - req.enqueuedAt);
      diagCollector.recordWriteQueueDepth(writeQueue.length);

      const lock: Lock = { boxIndex: freeIndex, epoch: entry.epoch };
      req.resolve(lock);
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

  /**
   * Deliver a Tier 1 message into an actor's existing delivery path.
   * Local actors enqueue on their pump; workers receive a `MSG`.
   */
  function deliverToActor(targetId: ActorId, message: Message): ActorSendResult {
    const target = actors.get(targetId);
    if (!target || target.terminated) {
      return actorErr("actor_terminated", `Actor terminated: ${message.msg}`);
    }

    const channel = getChannelForActor(targetId);
    if (channel) {
      const sent = safeTry(() => channel.send({ type: "MSG", data: message } as MainToWorkerMessage));
      return sent.isErr ? actorErr("delivery_failed", sent.error) : actorOk();
    }

    if (!target.local) {
      return actorErr("delivery_failed", `Actor has no delivery path: ${targetId}`);
    }
    target.local.enqueue(message);
    return actorOk();
  }

  /** Bind (once) and retain a cluster for this supervisor. */
  function bindCluster(cluster: ClusterGroup | undefined): ClusterRuntime | undefined {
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

  /** Inbound cluster envelope → local actor delivery (fire-and-forget). */
  function handleRemoteEnvelope(envelope: RemoteEnvelope): void {
    if (envelope.to.node !== nodeId) return;
    const targetId = addressToId.get(addressKey(envelope.to));
    if (!targetId) return;
    deliverToActor(targetId, { msg: envelope.msg, data: envelope.data, from: envelope.from });
  }

  /**
   * Route a directed message from `from` to `to`. Same-node targets stay local;
   * clustered targets go through their cluster transport. Unclustered actors
   * remain local-only, and cross-cluster sends are rejected.
   */
  async function routeSend(
    from: ActorAddress,
    to: ActorAddress,
    msg: string,
    data?: unknown,
  ): Promise<ActorSendResult> {
    if ((from.cluster ?? null) !== (to.cluster ?? null)) {
      return actorErr(
        "cluster_mismatch",
        `actors belong to different clusters: ${from.cluster ?? "local"} vs ${to.cluster ?? "local"}`,
      );
    }

    if (to.node === nodeId) {
      const targetId = addressToId.get(addressKey(to));
      if (!targetId) {
        return actorErr("unknown_address", `Unknown actor address: ${to.node}/${to.actor}`);
      }
      return deliverToActor(targetId, { msg, data, from });
    }

    if (!to.cluster) {
      return actorErr("cluster_mismatch", "unclustered actors are local-only");
    }
    const cluster = boundClusters.get(to.cluster);
    if (!cluster) {
      return actorErr("unknown_node", `cluster not bound: ${to.cluster}`);
    }
    return cluster.sendDirected({ from, to, msg, data });
  }

  function errorDetail(result: { readonly raw?: unknown; readonly error: string }): string {
    return describeActorError(result).message;
  }

  /** Request/response with the same routing rules as `routeSend`. */
  async function routeRequest(
    from: ActorAddress,
    to: ActorAddress,
    msg: string,
    data?: unknown,
    options?: RequestOptions,
  ): Promise<Result<Message, ActorErrorCode>> {
    if ((from.cluster ?? null) !== (to.cluster ?? null)) {
      return actorFail<Message>(
        "cluster_mismatch",
        `actors belong to different clusters: ${from.cluster ?? "local"} vs ${to.cluster ?? "local"}`,
      );
    }
    const timeoutMs = clampRequestTimeout(options?.timeoutMs, DEFAULT_REQUEST_TIMEOUT_MS);

    if (to.node === nodeId) {
      const targetId = addressToId.get(addressKey(to));
      if (!targetId) {
        return actorFail<Message>("unknown_address", `Unknown actor address: ${to.node}/${to.actor}`);
      }
      return new Promise<Result<Message, ActorErrorCode>>((resolve) => {
        const id = randomUUID();
        const timer = setTimeout(() => {
          outboundRequests.delete(id);
          resolve(actorFail<Message>("request_timeout", `request timed out: ${to.actor}`));
        }, timeoutMs);
        outboundRequests.set(id, { target: to, resolve, timer });

        const delivery = deliverToActor(targetId, { msg, data, from, id });
        if (delivery.isErr) {
          clearTimeout(timer);
          outboundRequests.delete(id);
          resolve(actorFail<Message>(delivery.error, errorDetail(delivery)));
        }
      });
    }

    if (!to.cluster) {
      return actorFail<Message>("cluster_mismatch", "unclustered actors are local-only");
    }
    const cluster = boundClusters.get(to.cluster);
    if (!cluster) {
      return actorFail<Message>("unknown_node", `cluster not bound: ${to.cluster}`);
    }

    const reply = await cluster.requestDirected({ from, to, msg, data, timeoutMs });
    if (reply.isErr) {
      return actorFail<Message>(reply.error, errorDetail(reply));
    }
    return Ok({ msg: reply.value.msg, data: reply.value.data, from: reply.value.from });
  }

  /** `ctx.reply` — resolves a local outbound request or an inbound transport request. */
  function handleActorReply(actorId: ActorId, id: string | undefined, data?: unknown): boolean {
    if (!id) return false;

    const outbound = outboundRequests.get(id);
    if (outbound) {
      const state = actors.get(actorId);
      // Only the request target may answer.
      if (!state || addressKey(state.address) !== addressKey(outbound.target)) return false;

      clearTimeout(outbound.timer);
      outboundRequests.delete(id);
      outbound.resolve(Ok({ msg: "reply", data, from: state.address }));
      return true;
    }

    const inbound = inboundRequests.get(id);
    if (inbound && inbound.targetId === actorId) {
      inbound.reply(data);
      return true;
    }
    return false;
  }

  /** Inbound cluster request → local actor, awaiting `ctx.reply`. */
  function handleInboundRequest(
    envelope: RemoteEnvelope,
    reply: (data?: unknown) => void,
    fail: (error: ActorError) => void,
  ): (() => void) | void {
    const targetId = addressToId.get(addressKey(envelope.to));
    if (!targetId) {
      fail({ code: "unknown_address", message: `Unknown actor address: ${envelope.to.node}/${envelope.to.actor}` });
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
      fail({ code: delivery.error, message: errorDetail(delivery) });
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
    pubSub.publish(message);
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
   * Claim a FREE box for a writer — shared by worker WRITE_REQUEST and local
   * ctx.write. Returns the lock, or null when the pool is exhausted (caller
   * queues) or the actor is gone.
   */
  function claimFreeBox(
    actorId: ActorId,
    req: { msg: string; fmt: FmtType; share: ShareConfig },
  ): Lock | null {
    const state = actors.get(actorId);
    if (!state || state.terminated) return null;

    const freeIndex = boxEntries.findIndex((e) => e.state === "FREE");
    if (freeIndex === -1) return null;

    const entry = boxEntries[freeIndex]!;
    entry.state = "WRITING";
    entry.from = actorId;
    entry.msg = req.msg;
    entry.type = req.fmt;
    entry.share = req.share;
    entry.writer = actorId;
    entry.epoch++;

    const leaseMs = actorTimeouts[state.config.name ?? ""] ?? defaultLeaseMs;
    entry.expiresAt = Date.now() + leaseMs;

    return { boxIndex: freeIndex, epoch: entry.epoch };
  }

  function handleWriteRequest(
    actorId: ActorId,
    msg: { msg: string; fmt: FmtType; data: Uint8Array; share: ShareConfig },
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
        data: msg.data,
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

  function handleCommit(actorId: ActorId, lock: Lock): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;

    const entry = boxEntries[lock.boxIndex];
    if (!entry || entry.epoch !== lock.epoch) return;
    if (entry.state !== "WRITING" || entry.writer !== actorId) return;

    // Mark READY
    entry.state = "READY";
    const leaseMs = actorTimeouts[state.config.name ?? ""] ?? defaultLeaseMs;
    entry.expiresAt = Date.now() + leaseMs;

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
        handle: { boxIndex: lock.boxIndex, epoch: lock.epoch },
        from: state.address,
        msg: entry.msg,
        type: entry.type,
      };

      if (!inboxes.has(readerId)) {
        inboxes.set(readerId, []);
      }
      inboxes.get(readerId)!.push(inboxEntry);

      diagCollector.recordInboxDepth(readerId, inboxes.get(readerId)!.length);

      // Post INBOX to reader's worker — or enqueue for local-mode readers
      // (local callbacks always run via the async pump, never synchronously)
      const readerChannel = getChannelForActor(readerId);
      if (readerChannel) {
        readerChannel.send({
          type: "INBOX",
          handle: inboxEntry.handle,
          from: inboxEntry.from,
          msg: inboxEntry.msg,
          fmt: inboxEntry.type,
        } as MainToWorkerMessage);
      } else {
        const inboxMessage: Message = {
          msg: inboxEntry.msg,
          type: inboxEntry.type,
          handle: inboxEntry.handle,
          from: inboxEntry.from,
        };
        readerState.local?.deliverInbox(inboxMessage);
      }

      diagCollector.recordAuthorizationEvent(true);
    }

    // Deliver to main-thread subscribers directly (no worker channel needed)
    if (mainThreadReader && state.subscribers.size > 0) {
      const message: Message = {
        msg: entry.msg,
        type: entry.type,
        handle: { boxIndex: lock.boxIndex, epoch: lock.epoch },
        from: state.address,
      };
      for (const fn of state.subscribers) {
        fn(message);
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

  function handleError(actorId: ActorId, error: string): void {
    terminateActor(actorId, `error: ${error}`);
  }

  // Channel lookup for delivering INBOX messages
  const actorChannels = new Map<ActorId, ReturnType<typeof createMessageChannel>>();

  function getChannelForActor(actorId: ActorId): ReturnType<typeof createMessageChannel> | undefined {
    return actorChannels.get(actorId);
  }

  /** Message type → handler map */
  const messageHandlers: Record<string, (actorId: ActorId, msg: WorkerToMainMessage, channel: ReturnType<typeof createMessageChannel>) => void | Promise<void>> = {
    SEND: (actorId, msg) => {
      const m = msg as WorkerSendMessage;
      handleSend(actorId, m.msg, m.data);
    },
    HEARTBEAT: (actorId) => handleHeartbeat(actorId),
    WRITE_REQUEST: (actorId, msg, channel) => {
      const m = msg as WriteRequestMessage;
      handleWriteRequest(actorId, m, channel);
    },
    COMMIT: (actorId, msg) => handleCommit(actorId, (msg as CommitMessage).lock),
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
        const callbackString = request.callback;
        const dangerousPatterns = [/\brequire\s*\(/, /\bprocess\b/, /\bglobalThis\b/, /\bimport\s*\(/, /\beval\s*\(/, /\bFunction\s*\(/];
        if (dangerousPatterns.some((p) => p.test(callbackString))) {
          throw new Error("Callback contains potentially dangerous code patterns");
        }
        const callback = new Function("return " + callbackString)() as ActorCallback;
        if (typeof callback !== "function") throw new Error("Invalid callback: not a function");
        // Children inherit the spawner's mode: a worker's children are workers
        // (CHILD_MESSAGE routing + restricted refs assume a worker child).
        const cluster = request.cluster ? boundClusters.get(request.cluster) : undefined;
        const child = spawnActor(callback, { ...request.config, mode: "worker", cluster });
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
          error: { code: "actor_terminated", message: "sender terminated" },
        } as MainToWorkerMessage);
        return;
      }
      checkLeases();
      const result = await routeSend(sender.address, request.to, request.msg, request.data);
      if (result.isOk) {
        channel.send({ type: "SEND_RESULT", requestId: request.requestId } as MainToWorkerMessage);
      } else {
        const error = result.raw ?? { code: result.error, message: result.error };
        channel.send({ type: "SEND_RESULT", requestId: request.requestId, error } as MainToWorkerMessage);
      }
    },
    REQUEST: async (actorId, msg, channel) => {
      const request = msg as RequestToMessage;
      const sender = actors.get(actorId);
      if (!sender || sender.terminated) {
        channel.send({
          type: "REQUEST_RESULT",
          requestId: request.requestId,
          error: { code: "actor_terminated", message: "sender terminated" },
        } as MainToWorkerMessage);
        return;
      }
      checkLeases();
      const result = await routeRequest(sender.address, request.to, request.msg, request.data, {
        timeoutMs: request.timeoutMs,
      });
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
        const error = result.raw ?? { code: result.error, message: result.error };
        channel.send({ type: "REQUEST_RESULT", requestId: request.requestId, error } as MainToWorkerMessage);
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
        error?: ActorError;
      }): void => {
        channel.send({ type: "STATE_RESULT", requestId: op.requestId, ...payload } as MainToWorkerMessage);
      };

      if (!state || state.terminated) {
        send({ error: { code: "actor_terminated", message: "actor terminated" } });
        return;
      }
      if (!stateStore) {
        send({ error: { code: "store_unavailable", message: "persistence is not configured" } });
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
            code: "delivery_failed",
            message: error instanceof Error ? error.message : String(error),
          },
        });
      }
    },
    CAPABILITY_OP: async (actorId, msg, channel) => {
      const op = msg as CapabilityOpMessage;
      const namespace = createCapabilityNamespace(actorId);
      let capability: Capability | undefined;
      let failure: ActorError | undefined;

      if (op.op === "share") {
        const result = await namespace.share(op.capabilityId, op.to!);
        if (result.isOk) capability = result.value;
        else failure = { code: result.error, message: errorDetail(result) };
      } else if (op.op === "transfer") {
        const result = await namespace.transfer(op.capabilityId, op.to!);
        if (result.isErr) failure = { code: result.error, message: errorDetail(result) };
      } else {
        const result = await namespace.extend(op.capabilityId, op.constraints ?? {});
        if (result.isOk) capability = result.value;
        else failure = { code: result.error, message: errorDetail(result) };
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
   * Zero-copy SAB read shared by main-thread ActorRef.read and local-mode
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

    const raw = memoryPool.readBox(msg.handle.boxIndex);
    const decoder = new TextDecoder();
    /** Strip trailing null bytes for text/JSON decoding */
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
  }

  function spawnActor(callback: ActorCallback, options?: ActorConfig): ActorRef {
    if (!options?.internal) {
      let userActors = 0;
      for (const actor of actors.values()) {
        if (!actor.config.internal) userActors++;
      }
      if (userActors >= maxActors) {
        throw new Error(`Max actors limit reached: ${maxActors}`);
      }
    }

    const mode: ActorMode = options?.mode ?? "local";
    if (mode === "remote") {
      throw new Error("remote mode not implemented (Phase 4: remote message transport)");
    }
    if (mode !== "local" && mode !== "worker") {
      throw new Error(`Unknown actor mode: ${mode as string}`);
    }
    bindCluster(options?.cluster);
    if (mode === "local") return spawnLocalActor(callback, options);

    const actorId = generateId("actor");
    const address = registerAddress(actorId, options);
    registerCapabilities(actorId, options?.capabilities);
    const worker = new Worker(workerPath, {
      workerData: { sab: memoryPool.sab },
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
    channel.send({
      type: "INIT",
      callback: callback.toString(),
      config: {
        // Resolve boxSize to bytes — workers must not re-parse the raw config
        // (Number("1mb") === NaN silently breaks box offsets)
        memory: { poolSize: memoryConfig.poolSize, boxSize: memoryPool.boxSize },
        timeouts: config.timeouts ?? { defaultLeaseMs: 5000 },
      },
      actorId,
      address,
      cluster: options?.cluster?.name,
      dataActor: ensureDataActor()?.address,
    } as MainToWorkerMessage);

    // Listen for all worker messages
    channel.onMessage((msg) => handleWorkerMessage(actorId, msg, channel));

    const state: InternalActorState = {
      id: actorId,
      address,
      worker,
      config: options ?? {},
      createdAt: Date.now(),
      heartbeats: 0,
      lastHeartbeatAt: Date.now(),
      messagesSent: 0,
      subscribers: new Set(),
      linkedActors: new Set(),
      monitoredActors: new Set(),
      terminated: false,
      ownedTasks: new Map(),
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
        terminateActor(actorId, `worker_error: ${message}`);
      }
    });

    diagCollector.recordActorStart(actorId);

    return createActorRef({
      id: actorId,
      address,
      sendToWorker: (msg) => channel.send(msg),
      subscribeToMessages: (fn) => {
        state.subscribers.add(fn);
        return () => state.subscribers.delete(fn);
      },
      terminate: () => terminateActor(actorId),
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

  /**
   * Local-mode actor — runs the callback in-process with full lexical scope.
   * Same ActorRef shape, same supervision, same Tier 1/2 routing as workers;
   * no serialization, no worker thread, no fault boundary (a throw terminates
   * the actor via the standard error path — isolation requires mode: "worker").
   */
  function spawnLocalActor(callback: ActorCallback, options?: ActorConfig): ActorRef {
    const actorId = generateId("actor");
    const address = registerAddress(actorId, options);
    registerCapabilities(actorId, options?.capabilities);
    const fmt = createFormatUtils();
    const queue: unknown[] = [];
    let pumping = false;

    const self: ActorSelf = {
      id: actorId,
      address,
      emit: (msg, data) => handleSend(actorId, msg, data),
    };

    const commitLocalWrite = (id: ActorId, lock: Lock, data: Uint8Array): void => {
      memoryPool.writeBox(lock.boxIndex, data);
      handleCommit(id, lock);
    };

    // Settle-notification for owned tasks: plain envelope via handleSend.
    // A throwing subscriber follows the pump error path (actor terminates
    // rather than crashing the process on unhandled rejection).
    const taskWatcher = watchTaskSettlement({
      send: (envelope) => handleSend(actorId, "task-settled", envelope),
      onUndeliverable: (name) => handleError(actorId, `task-settled undeliverable: ${name}`),
      onSettled: (name) => {
        const live = actors.get(actorId);
        if (live) live.ownedTasks.delete(name);
      },
    });

    const ctx: ActorContext = {
      heartbeat: () => handleHeartbeat(actorId),
      terminate: () => terminateActor(actorId),
      get isCancelled() {
        const state = actors.get(actorId);
        return state ? state.terminated : true;
      },
      write: (params) => new Promise<Result<Lock, string>>((resolve) => {
        const { msg, type, data, share = "owner" } = params;
        const st = actors.get(actorId);
        if (!st || st.terminated) { resolve(Err("actor terminated")); return; }
        checkLeases();
        const lock = claimFreeBox(actorId, { msg, fmt: type, share });
        if (lock) {
          commitLocalWrite(actorId, lock, data);
          resolve(Ok(lock));
        } else {
          writeQueue.push({
            actorId,
            msg,
            fmt: type,
            data,
            share,
            resolve: (queuedLock) => {
              commitLocalWrite(actorId, queuedLock, data);
              resolve(Ok(queuedLock));
            },
            reject: () => {},
            enqueuedAt: Date.now(),
          });
          diagCollector.recordWriteQueueDepth(writeQueue.length);
        }
      }),
      read: (msg: Message) => readReadyBox(msg, options?.name),
      release: (handle) => handleRelease(actorId, handle),
      resources: createLocalResourcesProxy(actorId),
      link: (actor) => handleLink(actorId, toAddress(actor)),
      monitor: (actor) => handleMonitor(actorId, toAddress(actor)),
      send: async (to, msg, data) => {
        checkLeases();
        return routeSend(address, toAddress(to), msg, data);
      },
      request: (to, msg, data, options) => {
        checkLeases();
        return routeRequest(address, toAddress(to), msg, data, options);
      },
      reply: (m, data) => handleActorReply(actorId, m.id, data),
      capabilities: createCapabilityNamespace(actorId),
      data: createDataNamespace(address),
      state: createStateNamespace(address),
      fanOut: <R>(
        targets: readonly (ActorRef | ActorAddress)[],
        msg: string,
        options?: FanOutOptions<R>,
      ): Promise<FanOutReport<R>> =>
        runFanOut<R>({
          targets,
          options,
          request: (target, data) => {
            checkLeases();
            return routeRequest(address, toAddress(target), msg, data, { timeoutMs: options?.timeoutMs });
          },
        }),
      // Local children stay local (same process, no boundary) — explicit so a
      // future default change cannot silently isolate them. Cluster is inherited.
      spawn: async (childCallback: ActorCallback): Promise<ActorRef> =>
        spawnActor(childCallback, { mode: "local", cluster: options?.cluster }),
      fmt,
      match,
      // Owned tasks live supervisor-side (same process). Settle notifies via
      // handleSend — a plain envelope, no cloning involved.
      task: <T>(name: string, executor: Executor<T>, options?: SuperPromiseOptions): SuperPromise<T> => {
        const st = actors.get(actorId);
        if (st) {
          const prev = st.ownedTasks.get(name);
          if (prev) { prev.abort(); st.ownedTasks.delete(name); }
        }
        const sp = superPromise(executor, options);
        const st2 = actors.get(actorId);
        if (st2) st2.ownedTasks.set(name, sp as SuperPromise<unknown>);
        taskWatcher.watch(name, sp);
        return sp;
      },
      abortTask: (name: string): boolean => {
        const st = actors.get(actorId);
        if (!st) return false;
        const sp = st.ownedTasks.get(name);
        if (!sp) return false;
        sp.abort();
        st.ownedTasks.delete(name);
        return true;
      },
    };

    // Async FIFO pump — send() returns before delivery, matching worker
    // semantics. Sequential: each callback settles before the next starts.
    const pump = (): void => {
      if (pumping) return;
      pumping = true;
      queueMicrotask(async () => {
        try {
          while (queue.length > 0) {
            const state = actors.get(actorId);
            if (!state || state.terminated) { queue.length = 0; break; }
            const data = queue.shift();
            const result = await safeTry(() => callback(self, data, ctx));
            if (result.isErr) {
              queue.length = 0;
              handleError(actorId, result.error);
              break;
            }
          }
        } finally {
          pumping = false;
          const state = actors.get(actorId);
          if (queue.length > 0) {
            if (state && !state.terminated) pump();
            else queue.length = 0;
          }
        }
      });
    };

    const enqueue = (msg: unknown): void => {
      queue.push(msg);
      pump();
    };

    const state: InternalActorState = {
      id: actorId,
      address,
      config: options ?? {},
      createdAt: Date.now(),
      heartbeats: 0,
      lastHeartbeatAt: Date.now(),
      messagesSent: 0,
      subscribers: new Set(),
      linkedActors: new Set(),
      monitoredActors: new Set(),
      terminated: false,
      ownedTasks: new Map(),
      local: {
        callback,
        self,
        ctx,
        enqueue,
        deliverInbox: (msg: Message) => {
          queue.push(msg);
          pump();
        },
      },
    };
    actors.set(actorId, state);
    inboxes.set(actorId, []);

    diagCollector.recordActorStart(actorId);

    return createActorRef({
      id: actorId,
      address,
      sendToWorker: (msg) => {
        const st = actors.get(actorId);
        if (!st || st.terminated) return;
        // Only SPAWN reaches here via ActorRef.receive — invoke via pump
        if (msg.type === "SPAWN") enqueue((msg as WorkerSpawnPayload).data);
      },
      subscribeToMessages: (fn) => {
        state.subscribers.add(fn);
        return () => state.subscribers.delete(fn);
      },
      terminate: () => terminateActor(actorId),
      readFromBox: (msg: Message): ChainableReader | null => {
        return readReadyBox(msg, state.config.name);
      },
      releaseBox: (handle: Lock) => {
        handleRelease(actorId, handle);
      },
      getDiagnostics: () => getActorDiagnostics(actorId),
      linkTo: (other) => handleLink(actorId, toAddress(other)),
      monitor: (other) => handleMonitor(actorId, toAddress(other)),
    });
  }

  /** Local-mode resource proxy — direct execute, same timeout semantics as workers. */
  function createLocalResourcesProxy(actorId: ActorId): ActorContext["resources"] {
    return new Proxy(
      {} as Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>>,
      {
        get: (_t, resource: string) => new Proxy(
          {} as Record<string, (...args: unknown[]) => Promise<unknown>>,
          {
            get: (_t, method: string) => (...args: unknown[]) =>
              new Promise<unknown>((resolve, reject) => {
                const auth = authorizeResource(actorId, resource, method);
                if (!auth.ok) {
                  reject(auth.message);
                  return;
                }
                const timeout = config.timeouts?.defaultLeaseMs ?? 30_000;
                const timer = setTimeout(() => {
                  reject(`Resource request timeout: ${resource}.${method}`);
                }, timeout);
                const start = performance.now();
                resourceManager.execute(resource, method, args[0]).then(
                  (value) => {
                    clearTimeout(timer);
                    diagCollector.recordResourceCall(performance.now() - start);
                    resolve(value);
                  },
                  (err: unknown) => {
                    clearTimeout(timer);
                    reject(err instanceof Error ? err.message : String(err));
                  },
                );
              }),
          },
        ),
      },
    );
  }

  function terminateActor(target: ActorId | ActorAddress, reason?: string): void {
    const actorId = resolveTargetId(target);
    if (actorId === undefined) return;
    const state = actors.get(actorId);
    if (!state || state.terminated) return;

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

    // Force-release all boxes where this actor is writer or reader
    for (let i = 0; i < memoryConfig.poolSize; i++) {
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

    // Abort actor-owned SuperPromises (local mode; worker tasks die with the
    // worker below). Abort settles them Err("Aborted") — no settle message is
    // delivered to a terminated actor.
    for (const [, sp] of state.ownedTasks) sp.abort();
    state.ownedTasks.clear();

    serveWriteQueue();

    // Terminate worker (worker-mode only — local actors have no thread)
    state.worker?.terminate();
    actorChannels.delete(actorId);

    // Fail pending requests that involve this actor (no hang, no leak)
    for (const [requestId, pending] of [...outboundRequests]) {
      if (addressKey(pending.target) === addressKey(state.address)) {
        clearTimeout(pending.timer);
        outboundRequests.delete(requestId);
        pending.resolve(actorFail<Message>("actor_terminated", `request target terminated: ${state.address.actor}`));
      }
    }
    for (const [requestId, pending] of [...inboundRequests]) {
      if (pending.targetId === actorId) {
        pending.fail({ code: "actor_terminated", message: "request target terminated" });
        inboundRequests.delete(requestId);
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

    actors.delete(actorId);

    // Notify group manager
    if (reason !== undefined && reason !== "shutdown") {
      groupManager.handleActorFailure(actorId, reason).catch(() => {});
    }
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

    return {
      id: groupState.id,
      spawn: (callback, options) => {
        const resolved: ActorConfig = {
          ...options,
          cluster: options?.cluster ?? groupConfig.cluster ?? config.cluster,
        };
        const actor = spawnActor(callback, resolved);
        groupManager.registerActor(groupState.id, actor.id, callback, resolved);
        return actor;
      },
      terminateAll: () => {
        for (const actorId of [...groupState.actorIds]) terminateActor(actorId);
        groupManager.destroyGroup(groupState.id);
      },
      read: (msg: Message): ChainableReader | null => {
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
      },
      release: (handle: Lock) => {
        const entry = boxEntries[handle.boxIndex];
        if (!entry || entry.epoch !== handle.epoch) return;
        entry.refCount = Math.max(0, entry.refCount - 1);
        if (entry.refCount <= 0) {
          resetBoxEntry(handle.boxIndex);
          serveWriteQueue();
        }
      },
    };
  }

  // ============================================================================
  // Diagnostics
  // ============================================================================

  function getActorDiagnostics(actorId: ActorId): Result<ActorDiagnostics, string> {
    const state = actors.get(actorId);
    if (!state) return Err(`Actor not found: ${actorId}`);
    return Ok(diagCollector.buildActorDiagnostics(actorId, state));
  }

  function getSupervisorDiagnostics(): Result<SupervisorDiagnostics, string> {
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
    }));
  }

  // ============================================================================
  // Supervisor object
  // ============================================================================

  return Object.freeze({
    id,
    node: nodeId,
    spawn: (callback: ActorCallback, options?: ActorConfig) => {
      const resolved: ActorConfig = { ...options, cluster: options?.cluster ?? config.cluster };
      const actor = spawnActor(callback, resolved);
      groupManager.registerActor(rootGroupState.id, actor.id, callback, resolved);
      return actor;
    },
    send: async (to, msg, data) => {
      checkLeases();
      const target = toAddress(to);
      const from: ActorAddress = target.cluster
        ? { cluster: target.cluster, node: nodeId, actor: MAIN_THREAD }
        : MAIN_THREAD_ADDRESS;
      return routeSend(from, target, msg, data);
    },
    request: async (to, msg, data, options) => {
      checkLeases();
      const target = toAddress(to);
      const from: ActorAddress = target.cluster
        ? { cluster: target.cluster, node: nodeId, actor: MAIN_THREAD }
        : MAIN_THREAD_ADDRESS;
      return routeRequest(from, target, msg, data, options);
    },
    data: createDataNamespace(MAIN_DATA_ADDRESS),
    fanOut: <R>(
      targets: readonly (ActorRef | ActorAddress)[],
      msg: string,
      options?: FanOutOptions<R>,
    ): Promise<FanOutReport<R>> =>
      runFanOut<R>({
        targets,
        options,
        request: (target, data) => {
          checkLeases();
          const targetAddress = toAddress(target);
          const from: ActorAddress = targetAddress.cluster
            ? { cluster: targetAddress.cluster, node: nodeId, actor: MAIN_THREAD }
            : MAIN_THREAD_ADDRESS;
          return routeRequest(from, targetAddress, msg, data, { timeoutMs: options?.timeoutMs });
        },
      }),
    createGroup,
    terminateActor,
    shutdown: async () => {
      for (const [actorId] of actors) terminateActor(actorId, "shutdown");
      for (const pending of outboundRequests.values()) {
        clearTimeout(pending.timer);
        pending.resolve(actorFail<Message>("actor_terminated", "supervisor shutdown"));
      }
      outboundRequests.clear();
      for (const pending of inboundRequests.values()) {
        pending.fail({ code: "actor_terminated", message: "supervisor shutdown" });
      }
      inboundRequests.clear();
      await resourceManager.releaseAll();
      pubSub.clear();
      for (const cluster of boundClusters.values()) await cluster.release();
      boundClusters.clear();
    },
    subscribe: pubSub.subscribe as unknown as Supervisor["subscribe"],
    getDiagnostics: getSupervisorDiagnostics,
  });
}
