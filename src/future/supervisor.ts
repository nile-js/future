import { Worker } from "node:worker_threads";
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
import type {
  ActorCallback,
  ActorConfig,
  ActorContext,
  ActorDiagnostics,
  ActorGroup,
  ActorGroupConfig,
  ActorId,
  ActorMode,
  ActorRef,
  ActorSelf,
  BoxEntry,
  ChainableReader,
  FmtType,
  InboxEntry,
  InternalActorState,
  Lock,
  MainToWorkerMessage,
  Message,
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
export function createSupervisor(config: SupervisorConfig): Supervisor {
  const id = generateId("supervisor");
  const memoryPool = createMemoryPool({ poolSize: config.memory.poolSize, boxSize: config.memory.boxSize });
  const resourceManager = createResourceManager(config.resources);
  const pubSub = createPubSub();
  const diagCollector = createDiagnosticsCollector(config.diagnostics);

  const actors = new Map<ActorId, InternalActorState>();
  const defaultLeaseMs = config.timeouts?.defaultLeaseMs ?? 5000;
  const actorTimeouts = config.timeouts?.actorTimeouts ?? {};

  /** Sentinel ID for the main-thread reader (always authorized, excluded from refCount) */
  const MAIN_THREAD = "__main_thread__";

  const workerPath = new URL("./worker-bootstrap.ts", import.meta.url).pathname;

  // ============================================================================
  // BoxEntry[] — supervisor-side state tracking (replaces SAB state board)
  // ============================================================================

  const boxEntries: BoxEntry[] = Array.from({ length: config.memory.poolSize }, () => ({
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
  // Write queue (FIFO box assignment)
  // ============================================================================

  const writeQueue: WriteRequest[] = [];

  // ============================================================================
  // Lease cleanup (ADR 004: opportunistic on any interaction)
  // ============================================================================

  function checkLeases(): void {
    const now = Date.now();
    for (let i = 0; i < config.memory.poolSize; i++) {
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

  function handleSend(actorId: ActorId, msg: string, data?: unknown): void {
    const state = actors.get(actorId);
    if (!state || state.terminated) return;
    checkLeases();
    diagCollector.recordActorMessage(actorId);
    state.messagesSent++;
    state.lastHeartbeatAt = Date.now();

    const message: Message = { msg, data, from: actorId };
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
    for (let i = 0; i < config.memory.poolSize; i++) {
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
        from: actorId,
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
        from: actorId,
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

    const start = performance.now();
    const result = await safeTry(() => resourceManager.execute(msg.resource, msg.method, msg.args));
    diagCollector.recordResourceCall(performance.now() - start);

    if (result.isOk) {
      channel.send({ type: "RESOURCE_RESPONSE", id: msg.id, result: result.value } as MainToWorkerMessage);
    } else {
      channel.send({ type: "RESOURCE_ERROR", id: msg.id, error: result.error } as MainToWorkerMessage);
    }
  }

  function handleLink(actorId: ActorId, otherId: ActorId): void {
    const state = actors.get(actorId);
    const other = actors.get(otherId);
    if (!state || !other) return;
    state.linkedActors.add(otherId);
    other.linkedActors.add(actorId);
  }

  function handleMonitor(actorId: ActorId, otherId: ActorId): void {
    const state = actors.get(actorId);
    const other = actors.get(otherId);
    if (!state || !other) return;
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
    SEND: (actorId, msg) => handleSend(actorId, (msg as any).msg, (msg as any).data),
    HEARTBEAT: (actorId) => handleHeartbeat(actorId),
    WRITE_REQUEST: (actorId, msg, channel) => handleWriteRequest(actorId, msg as any, channel),
    COMMIT: (actorId, msg) => handleCommit(actorId, (msg as any).lock),
    RELEASE: (actorId, msg) => handleRelease(actorId, (msg as any).lock),
    RESOURCE_REQUEST: (actorId, msg, channel) => handleResourceRequest(actorId, msg as any, channel),
    LINK: (actorId, msg) => handleLink(actorId, (msg as any).actorId),
    MONITOR: (actorId, msg) => handleMonitor(actorId, (msg as any).actorId),
    ERROR: (actorId, msg) => handleError(actorId, (msg as any).error),
    SPAWN_CHILD: (actorId, msg, channel) => {
      try {
        const callbackString = (msg as any).callback;
        const dangerousPatterns = [/\brequire\s*\(/, /\bprocess\b/, /\bglobalThis\b/, /\bimport\s*\(/, /\beval\s*\(/, /\bFunction\s*\(/];
        if (dangerousPatterns.some((p) => p.test(callbackString))) {
          throw new Error("Callback contains potentially dangerous code patterns");
        }
        const callback = new Function("return " + callbackString)() as ActorCallback;
        if (typeof callback !== "function") throw new Error("Invalid callback: not a function");
        // Children inherit the spawner's mode: a worker's children are workers
        // (CHILD_MESSAGE routing + restricted refs assume a worker child).
        const child = spawnActor(callback, { ...(msg as any).config, mode: "worker" });
        channel.send({ type: "CHILD_SPAWNED", requestId: (msg as any).requestId, childId: child.id } as MainToWorkerMessage);
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        channel.send({ type: "CHILD_SPAWN_ERROR", requestId: (msg as any).requestId, error: errorMessage } as MainToWorkerMessage);
      }
    },
    TERMINATE_CHILD: (_actorId, msg) => terminateActor((msg as any).childId),
    CHILD_MESSAGE: (_actorId, msg) => {
      const { childId, data } = msg as { childId: ActorId; data: unknown };
      const childChannel = getChannelForActor(childId);
      if (childChannel) {
        childChannel.send({ type: "MSG", data } as MainToWorkerMessage);
      }
    },
  };

  function handleWorkerMessage(
    actorId: ActorId,
    msg: WorkerToMainMessage,
    channel: ReturnType<typeof createMessageChannel>,
  ): void {
    const handler = messageHandlers[msg.type];
    if (handler) handler(actorId, msg, channel);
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
    if (actors.size >= config.maxActors) {
      throw new Error(`Max actors limit reached: ${config.maxActors}`);
    }

    const mode: ActorMode = options?.mode ?? "local";
    if (mode === "remote") {
      throw new Error("remote mode not implemented (Phase 4: remote message transport)");
    }
    if (mode !== "local" && mode !== "worker") {
      throw new Error(`Unknown actor mode: ${mode as string}`);
    }
    if (mode === "local") return spawnLocalActor(callback, options);

    const actorId = generateId("actor");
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
        memory: { poolSize: config.memory.poolSize, boxSize: memoryPool.boxSize },
        timeouts: config.timeouts ?? { defaultLeaseMs: 5000 },
      },
      actorId,
    } as MainToWorkerMessage);

    // Listen for all worker messages
    channel.onMessage((msg) => handleWorkerMessage(actorId, msg, channel));

    const state: InternalActorState = {
      id: actorId,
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
      linkTo: (otherId) => {
        state.linkedActors.add(otherId);
        const other = actors.get(otherId);
        if (other) other.linkedActors.add(actorId);
      },
      monitor: (otherId) => {
        state.monitoredActors.add(otherId);
      },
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
    const fmt = createFormatUtils();
    const queue: unknown[] = [];
    let pumping = false;

    const self: ActorSelf = {
      id: actorId,
      send: (msg, data) => handleSend(actorId, msg, data),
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
      resources: createLocalResourcesProxy(),
      link: (actor: ActorRef) => handleLink(actorId, actor.id),
      monitor: (actor: ActorRef) => handleMonitor(actorId, actor.id),
      // Local children stay local (same process, no boundary) — explicit so a
      // future default change cannot silently isolate them.
      spawn: async (childCallback: ActorCallback): Promise<ActorRef> =>
        spawnActor(childCallback, { mode: "local" }),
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
      linkTo: (otherId) => {
        state.linkedActors.add(otherId);
        const other = actors.get(otherId);
        if (other) other.linkedActors.add(actorId);
      },
      monitor: (otherId) => {
        state.monitoredActors.add(otherId);
      },
    });
  }

  /** Local-mode resource proxy — direct execute, same timeout semantics as workers. */
  function createLocalResourcesProxy(): ActorContext["resources"] {
    return new Proxy(
      {} as Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>>,
      {
        get: (_t, resource: string) => new Proxy(
          {} as Record<string, (...args: unknown[]) => Promise<unknown>>,
          {
            get: (_t, method: string) => (...args: unknown[]) =>
              new Promise<unknown>((resolve, reject) => {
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

  function terminateActor(actorId: ActorId, reason?: string): void {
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
          fn({ msg: "DOWN", data: { id: actorId, reason: reason ?? "terminated" }, from: "system" as ActorId });
        }
      }
    }

    // Force-release all boxes where this actor is writer or reader
    for (let i = 0; i < config.memory.poolSize; i++) {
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
        const actor = spawnActor(callback, options);
        groupManager.registerActor(groupState.id, actor.id, callback, options);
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
    for (let i = 0; i < config.memory.poolSize; i++) {
      if (boxEntries[i]!.state !== "FREE") boxesInUse++;
    }

    return Ok(diagCollector.buildSupervisorDiagnostics({
      activeActors: actors.size,
      totalSpawned: idCounter,
      totalTerminated: idCounter - actors.size,
      poolSize: config.memory.poolSize,
      boxesInUse,
      actors: actorDiagnostics,
    }));
  }

  // ============================================================================
  // Supervisor object
  // ============================================================================

  return Object.freeze({
    id,
    spawn: (callback: ActorCallback, options?: ActorConfig) => {
      const actor = spawnActor(callback, options);
      groupManager.registerActor(rootGroupState.id, actor.id, callback, options);
      return actor;
    },
    createGroup,
    terminateActor,
    shutdown: async () => {
      for (const [actorId] of actors) terminateActor(actorId, "shutdown");
      await resourceManager.releaseAll();
      pubSub.clear();
    },
    subscribe: pubSub.subscribe as unknown as Supervisor["subscribe"],
    getDiagnostics: getSupervisorDiagnostics,
  });
}
