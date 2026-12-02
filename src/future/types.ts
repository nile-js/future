import type { Result } from "slang-ts";
import type { Executor, SuperPromise, SuperPromiseOptions } from "slang-ts";
import type { MaxActors } from "./limits";

/** Unique actor identifier — string for debuggability and hash-map keys */
export type ActorId = string;
/**
 * Routable actor identity (Phase 3) — plain serializable data, never a process
 * handle. `node` identifies the runtime that owns the actor; transport for a
 * node is resolved separately (Phase 4), so addresses stay transport-agnostic.
 * `actor` is the stable `ActorConfig.name` when set, else the instance id.
 */
export type ActorAddress = {
  /** Cluster scope — absent for unclustered actors. Opaque to user code. */
  readonly cluster?: string;
  readonly node: string;
  readonly actor: string;
};
/**
 * Typed delivery failure for directed sends — branch on `code`, log `message`.
 * Transport reuses the same codes instead of inventing a second error model.
 */
export type ActorErrorCode =
  | "unknown_address"
  | "actor_terminated"
  | "unknown_node"
  | "transport_failed"
  | "auth_failed"
  | "cluster_mismatch"
  | "rate_limited"
  | "send_timeout"
  | "request_timeout"
  | "data_not_found"
  | "store_unavailable"
  | "delivery_failed";
export type ActorError = { readonly code: ActorErrorCode; readonly message: string };
/**
 * Directed-send outcome. `error` is the machine-readable code (slang `Err`
 * carries strings); the human-readable detail rides slang's non-enumerable
 * `raw` — `if (r.isErr) r.error === "unknown_node"; r.raw?.message`.
 */
export type ActorSendResult = Result<void, ActorErrorCode> & { readonly raw?: ActorError };

// ============================================================================
// Clusters & remote transport (Phase 4)
// ============================================================================

/** Address inside a cluster envelope — cluster is required on the wire. */
export type RemoteActorAddress = { readonly cluster: string; readonly node: string; readonly actor: string };

/** The single zod-validated envelope used by every transport. */
export type RemoteEnvelope = {
  readonly v: 1;
  readonly kind: "send" | "request" | "reply";
  readonly id: string;
  readonly ts: number;
  readonly from: RemoteActorAddress;
  readonly to: RemoteActorAddress;
  readonly msg: string;
  readonly data?: unknown;
  /** Request-only: how long the caller is willing to wait (clamped by the receiver). */
  readonly timeoutMs?: number;
  readonly sig: string;
};

/** Options for `request()`. */
export type RequestOptions = { readonly timeoutMs?: number };

// ============================================================================
// Capabilities (Phase 7)
// ============================================================================

/** Explicit authority over resources. Serializable; never widens on derivation. */
export type Capability = {
  readonly id: string;
  /** Resource name, or `"*"` for every resource. */
  readonly resource: string;
  /** Method allowlist; absent = every method. */
  readonly methods?: readonly string[];
  readonly expiresAt?: number;
  readonly maxUses?: number;
  readonly transferable: boolean;
  readonly shareable: boolean;
};

/** Narrowing constraints for `extend` — cannot exceed the source. */
export type CapabilityConstraints = {
  readonly resource?: string;
  readonly methods?: readonly string[];
  readonly expiresAt?: number;
  readonly maxUses?: number;
  readonly transferable?: boolean;
  readonly shareable?: boolean;
};

/** Actor-facing capability operations. Capabilities are local to a supervisor. */
export type CapabilityNamespace = {
  readonly share: (
    capability: Capability | string,
    to: ActorRef | ActorAddress,
  ) => Promise<Result<Capability, ActorErrorCode>>;
  readonly transfer: (
    capability: Capability | string,
    to: ActorRef | ActorAddress,
  ) => Promise<Result<void, ActorErrorCode>>;
  readonly extend: (
    capability: Capability | string,
    constraints: CapabilityConstraints,
  ) => Promise<Result<Capability, ActorErrorCode>>;
};

// ============================================================================
// Distributed data (Phase 8)
// ============================================================================

/** Serializable reference to a cached value on a cluster node. */
export type DataRef = {
  readonly cluster: string;
  readonly node: string;
  /** Hidden data actor on that node (internal). */
  readonly actor: string;
  readonly key: string;
};

export type DataOptions = { readonly ttlMs?: number };

/** Cluster-scoped data cache access. Values are JSON, not Tier 2 handles. */
export type DataNamespace = {
  readonly put: (value: unknown, options?: DataOptions) => Promise<Result<DataRef, ActorErrorCode>>;
  readonly get: (ref: DataRef) => Promise<Result<unknown, ActorErrorCode>>;
  readonly delete: (ref: DataRef) => Promise<Result<void, ActorErrorCode>>;
};

// ============================================================================
// Scheduler (Phase 9)
// ============================================================================

export type ScheduledJobKind = "every" | "at" | "cron";

export type ScheduledJob = {
  readonly id: string;
  readonly kind: ScheduledJobKind;
  /** Stops the job and removes it from the scheduler. */
  readonly cancel: () => void;
};

/** Optional scheduling facility above actors — not part of actor identity. */
export type Scheduler = {
  readonly every: (ms: number, handler: () => void | Promise<void>) => ScheduledJob;
  readonly at: (when: Date | number, handler: () => void | Promise<void>) => ScheduledJob;
  /** 5-field cron with timezone-aware matching. */
  readonly cron: (
    expression: string,
    handler: () => void | Promise<void>,
    options?: { readonly timezone?: string },
  ) => ScheduledJob;
  readonly cancel: (id: string) => boolean;
  readonly stop: () => void;
  readonly size: () => number;
};

// ============================================================================
// Persistence (Phase 10)
// ============================================================================

/** Minimal durable key-value store (SQLite-backed implementation provided). */
export type Store = {
  readonly get: <T = unknown>(key: string) => T | undefined;
  readonly set: (key: string, value: unknown) => void;
  readonly delete: (key: string) => boolean;
  readonly keys: (prefix?: string) => readonly string[];
  readonly close: () => void;
};

/** Actor-scoped durable state. Keys are namespaced by the actor's address. */
export type StateNamespace = {
  readonly get: (key: string) => Promise<Result<unknown, ActorErrorCode>>;
  readonly set: (key: string, value: unknown) => Promise<Result<void, ActorErrorCode>>;
  readonly delete: (key: string) => Promise<Result<void, ActorErrorCode>>;
  readonly keys: () => Promise<Result<readonly string[], ActorErrorCode>>;
};

/** Fan-out options — `data` and `reduce` run at the originator. */
export type FanOutOptions<R = unknown> = {
  /** Shared payload for every target (originator-side, never serialized). */
  readonly data?: unknown;
  /** Per-target payload builder (originator-side, never serialized). */
  readonly dataFor?: (target: ActorRef | ActorAddress, index: number) => unknown;
  readonly timeoutMs?: number;
  /** Defaults to targets.length; must be a positive integer. */
  readonly concurrency?: number;
  /** Called with successful replies in input order; absent when none succeeded. */
  readonly reduce?: (replies: readonly Message[]) => R;
};

/** Per-target fan-out outcome, identified by input index. */
export type FanOutEntry = {
  readonly index: number;
  readonly ok: boolean;
  readonly reply?: Message;
  readonly error?: ActorError;
};

/** Fan-out report — never rejects for target failures. */
export type FanOutReport<R = unknown> = {
  readonly results: readonly FanOutEntry[];
  readonly fulfilled: number;
  readonly failed: number;
  readonly reduced?: R;
  readonly reduceError?: ActorError;
};

export type ClusterTransportConfig =
  | {
      readonly type: "socket.io";
      readonly listen?: { readonly port: number; readonly host?: string };
      /** node id -> ws://host:port */
      readonly peers?: Readonly<Record<string, string>>;
    }
  | {
      readonly type: "http";
      readonly listen?: { readonly port: number; readonly host?: string };
      /** node id -> http://host:port */
      readonly peers?: Readonly<Record<string, string>>;
    };

export type ClusterPolicies = {
  /** Default 1 MiB. Applies to outbound and inbound frames. */
  readonly maxMessageBytes?: number;
  readonly rateLimit?: { readonly perSecond: number; readonly burst: number };
  /** Addressable actor names in this cluster. Omit to allow all. */
  readonly allowActors?: readonly string[];
  /** Bounded JSON data cache served by each node (Phase 8). */
  readonly dataCache?: {
    readonly maxEntries?: number;
    readonly ttlMs?: number;
    readonly maxBytes?: number;
  };
};

export type ClusterConfig = {
  readonly name: string;
  readonly transport: ClusterTransportConfig;
  /** Shared cluster secret — HMAC key for handshake and envelope signatures. */
  readonly auth: { readonly secret: string };
  readonly policies?: ClusterPolicies;
};

/**
 * Handle returned by `createClusterGroup`. Declare it on a supervisor, group,
 * or actor to bind that actor's communication to the cluster.
 * A handle is node-scoped — create one per runtime node.
 */
export type ClusterGroup = {
  readonly name: string;
  readonly config: ClusterConfig;
  /** Resolves once the listener is bound; exposes the actual port when `port: 0`. */
  readonly ready: () => Promise<{ readonly port?: number }>;
  /** Force-close the cluster regardless of supervisors still bound to it. */
  readonly close: () => Promise<void>;
};

/** Internal runtime shape — created by `createClusterGroup`. */
export type ClusterRuntime = ClusterGroup & {
  readonly sendDirected: (params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
  }) => Promise<ActorSendResult>;
  readonly onEnvelope: (fn: (envelope: RemoteEnvelope) => void) => () => void;
  /** Outbound request; resolves with the validated reply envelope. */
  readonly requestDirected: (params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
    readonly timeoutMs: number;
  }) => Promise<Result<RemoteEnvelope, ActorErrorCode>>;
  /**
   * Inbound request handler. The supervisor registers one; the returned cleanup
   * runs when the request times out or the transport gives up.
   */
  readonly onRequest: (
    handler: (
      envelope: RemoteEnvelope,
      reply: (data?: unknown) => void,
      fail: (error: ActorError) => void,
    ) => (() => void) | void,
  ) => () => void;
  /** Supervisor binding refcount; the listener closes when it reaches zero. */
  readonly retain: (node: string) => void;
  readonly release: () => Promise<void>;
};
/** Serialization format for shared-memory messages — determines encode/decode path */
export type FmtType = "json" | "string" | "binary" | "cbor";
/** Lock on a shared-memory box. Epoch prevents use-after-free on recycled boxes. */
export type Lock = { readonly boxIndex: number; readonly epoch: number };
/**
 * Share config — controls which actors can read a written message.
 * "owner" = writer + main-thread subscribers (default). "group" = same supervision group.
 * "linked" = actors linked to writer. Array = explicit allowlist.
 */
export type ShareConfig = "owner" | "group" | "linked" | readonly ActorId[];

/** BoxEntry — supervisor-side metadata per box. State machine: FREE → WRITING → READY → FREE */
export type BoxEntry = {
  state: "FREE" | "WRITING" | "READY";
  from: ActorId; msg: string; type: FmtType; share: ShareConfig;
  refCount: number; expiresAt: number; writer: ActorId | null;
  readers: Set<ActorId>; epoch: number;
};
/** InboxEntry — per-actor inbox item. Handle lets actor read SAB payload via ctx.read(). */
export type InboxEntry = { readonly handle: Lock; readonly from: ActorAddress; readonly msg: string; readonly type: FmtType };

/**
 * Message — unified envelope for Tier 1 (inline JSON) and Tier 2 (SAB reference).
 * Tier 1: data present, handle absent. Tier 2: handle present, data absent.
 * Supervisor auto-injects `from`; sender never sets it.
 */
export type Message = {
  readonly msg: string; readonly type?: FmtType; readonly data?: unknown;
  readonly handle?: Lock; readonly from: ActorAddress;
  /** Correlation id — present only on request messages; used by `ctx.reply`. */
  readonly id?: string;
};

/** A message that arrived through `request()` — `ctx.reply` always works on it. */
export type RequestMessage = Message & { readonly id: string };

/**
 * ActorSelf — minimal self-reference. `emit` broadcasts a Tier 1 signal to
 * subscribers; `send` on ctx is the directed path. `id` is the instance id,
 * `address` the routable identity.
 */
export type ActorSelf = {
  readonly emit: (msg: string, data?: unknown) => void;
  readonly id: ActorId;
  readonly address: ActorAddress;
};
/** ChainableReader — lazy decoder. `raw()` returns zero-copy SAB view (main thread only). */
export type ChainableReader = {
  readonly json: () => unknown; readonly string: () => string;
  readonly binary: () => Uint8Array; readonly cbor: () => unknown; readonly raw: () => Uint8Array;
};

/** FormatUtils — encoding/decoding on ctx.fmt. Typed alloc sub-methods create heap buffers (copied into SAB on write). */
export type FormatUtils = {
  readonly from: (data: string | object | Uint8Array) => Uint8Array;
  readonly encode: (data: unknown) => Uint8Array;
  readonly decode: (buffer: Uint8Array) => unknown;
  readonly json: { readonly encode: (obj: unknown) => Uint8Array; readonly decode: (buf: Uint8Array) => unknown };
  readonly string: { readonly encode: (str: string) => Uint8Array; readonly decode: (buf: Uint8Array) => string };
  readonly cbor: { readonly encode: (data: unknown) => Uint8Array; readonly decode: (buf: Uint8Array) => unknown };
  readonly alloc: ((size: number) => Uint8Array) & {
    readonly u8: (length: number) => Uint8Array; readonly i8: (length: number) => Int8Array;
    readonly u16: (length: number) => Uint16Array; readonly i16: (length: number) => Int16Array;
    readonly u32: (length: number) => Uint32Array; readonly i32: (length: number) => Int32Array;
    readonly u64: (length: number) => BigUint64Array; readonly i64: (length: number) => BigInt64Array;
    readonly f32: (length: number) => Float32Array; readonly f64: (length: number) => Float64Array;
  };
};

/**
 * ActorContext — actor's gateway to supervisor. `write` acquires box + encodes data.
 * `read` decodes a Message's handle into ChainableReader (null for Tier 1).
 * `release` frees a box when done reading.
 */
export type ActorContext = {
  readonly write: (params: {
    readonly msg: string; readonly type: FmtType; readonly data: Uint8Array; readonly share?: ShareConfig;
  }) => Promise<Result<Lock, string>>;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
  readonly heartbeat: () => void;
  readonly resources: Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>>;
  readonly link: (actor: ActorRef | ActorAddress) => void;
  readonly monitor: (actor: ActorRef | ActorAddress) => void;
  /**
   * Directed Tier 1 message to another actor by address. `Ok` means routed into
   * a live actor's delivery queue (not proof of handling). `Err` carries a
   * typed code: unknown address, terminated target, timeout, or foreign node.
   */
  readonly send: (to: ActorRef | ActorAddress, msg: string, data?: unknown) => Promise<ActorSendResult>;
  /** Request/response over messaging: resolves with the reply message. */
  readonly request: (
    to: ActorRef | ActorAddress,
    msg: string,
    data?: unknown,
    options?: RequestOptions,
  ) => Promise<Result<Message, ActorErrorCode>>;
  /**
   * Reply to a request message. Returns false when `m` is not a request
   * (no correlation id), so callers can detect misuse without an exception.
   */
  readonly reply: (m: Message, data?: unknown) => boolean;
  /** Capability share/transfer/extend for this actor's held capabilities. */
  readonly capabilities: CapabilityNamespace;
  /** Cluster data cache access (refs travel in messages; values are JSON). */
  readonly data: DataNamespace;
  /** Durable actor state (requires `SupervisorConfig.store`). */
  readonly state: StateNamespace;
  /** One request per target; collect outcomes and optionally reduce locally. */
  readonly fanOut: <R = unknown>(
    targets: readonly (ActorRef | ActorAddress)[],
    msg: string,
    options?: FanOutOptions<R>,
  ) => Promise<FanOutReport<R>>;
  readonly spawn: (callback: ActorCallback) => Promise<ActorRef>;
  readonly terminate: () => void;
  readonly isCancelled: boolean;
  readonly fmt: FormatUtils;
  /**
   * Start (or replace) a named owned computation. Registers the SuperPromise
   * under `name` — a duplicate aborts the previous one first — subscribes to
   * it (which starts the lazy executor), and returns it for direct await.
   * Settle auto-sends `task-settled` to self; abort via abortTask or terminate.
   */
  readonly task: <T>(name: string, executor: Executor<T>, options?: SuperPromiseOptions) => SuperPromise<T>;
  /** Abort a named owned task. Returns true when a running task was aborted. */
  readonly abortTask: (name: string) => boolean;
  /**
   * Tag-dispatch on message objects — `match(msg, { tag: (m) => ..., _: (m) => ... })`.
   * Same helper as the imported/bare-global `match`; on ctx so callbacks skip the import
   * (serialized callbacks have no outer scope, but ctx travels with them).
   */
  readonly match: MatchFn;
};

/**
 * Handler map for `match` — string keys dispatch on `msg.msg`, `_` is required fallback.
 * Handlers receive the full message, not the tag. Return types may differ per
 * arm; `match` returns their union (same as slang-ts `matchAll`).
 */
export type MatchHandlers<M = unknown> = {
  readonly [tag: string]: (msg: M) => unknown;
  readonly _: (msg: M) => unknown;
};

/** Union of a `match` handler map's return types. */
export type MatchReturn<M, P extends MatchHandlers<M>> = {
  [K in keyof P]: P[K] extends (msg: M) => infer R ? R : never;
}[keyof P];

/** Signature of the `match` message-dispatch helper (imported, ctx, or worker global). */
export type MatchFn = <M, P extends MatchHandlers<M>>(msg: M, handlers: P) => MatchReturn<M, P>;

/**
 * File-based handler source — pass `{ file: "./path/to/handler.ts" }` anywhere
 * an actor, VM, or WASM isolate accepts code, so handlers can live in their own
 * files with full editor support instead of inline functions or strings.
 */
export type FileSource = { readonly file: string };

/** Actor body. Runs in its own worker thread. */
export type ActorCallback = (self: ActorSelf, msg: unknown, ctx: ActorContext) => void | Promise<void>;

/** Actor input — inline callback (default) or a file exporting a default handler. */
export type ActorSource = ActorCallback | FileSource;

/** ActorRef — main-thread handle to a running actor. read/release are synchronous. */
export type ActorRef = {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly receive: (msg: unknown) => void;
  readonly subscribe: (fn: (msg: Message) => void) => () => void;
  readonly terminate: () => void;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
  readonly getDiagnostics: () => Result<ActorDiagnostics, string>;
  readonly link: (other: ActorRef | ActorAddress) => void;
  readonly monitor: (other: ActorRef | ActorAddress) => void;
};

/**
 * Per-actor config. `name` is both the timeout-override key and the routable
 * address component — it must be unique per supervisor and stays stable across
 * restarts. Unnamed actors get the instance id as their address component.
 */
export type ActorConfig = {
  readonly name?: string; readonly timeoutMs?: number;
  /** Cluster override for this actor (falls back to group/supervisor binding). */
  readonly cluster?: ClusterGroup;
  /** Initial capabilities held by this actor (enforced when configured). */
  readonly capabilities?: readonly Capability[];
  /** @internal Framework-owned actors (data cache) bypass the maxActors budget. */
  readonly internal?: boolean;
};

/** Strategy — controls failure blast radius: one-for-one, one-for-all, rest-for-one */
export type SupervisionStrategy = "one-for-one" | "one-for-all" | "rest-for-one";
/** Retry backoff — prevents thundering herd on rapid failures. */
export type RetryConfig = { readonly max: number; readonly backoff: "exponential" | "linear" | "fixed"; readonly delayMs?: number };
/** Actor group config — isolates supervision policies per group. */
export type ActorGroupConfig = {
  readonly strategy: SupervisionStrategy; readonly retry?: RetryConfig;
  /** Cluster inherited by every actor in this supervision group. */
  readonly cluster?: ClusterGroup;
};
/** Actor group — scoped spawn/terminate with shared supervision policy. */
export type ActorGroup = {
  readonly id: string;
  readonly spawn: (source: ActorSource, options?: ActorConfig) => ActorRef;
  readonly terminateAll: () => void;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
};

/** Resource method config — Zod schemas enforce contract at boundaries. */
export type ResourceMethodConfig = {
  readonly input: import("zod").ZodTypeAny;
  readonly output: import("zod").ZodTypeAny;
  readonly handler: (args: unknown) => unknown | Promise<unknown>;
};
/**
 * Resource config — method configs or cleanup functions. `release` is a top-level
 * cleanup hook called on actor termination, distinct from method-level cleanup.
 */
export type ResourceConfig = {
  readonly [method: string]: ResourceMethodConfig | (() => void | Promise<void>) | undefined;
  readonly release?: () => void | Promise<void>;
};
/** Resources config — centralizes resource definitions for the supervisor. */
export type ResourcesConfig = { readonly [resourceName: string]: ResourceConfig };

/** Memory config — poolSize/boxSize tradeoff: concurrency vs memory overhead. */
export type MemoryConfig = { readonly poolSize: number; readonly boxSize: string | number };
/** Timeout config — lease prevents indefinite resource holding. */
export type TimeoutConfig = { readonly defaultLeaseMs: number; readonly actorTimeouts?: Record<string, number> };
/**
 * Per-worker heap caps (Node-compatible surface).
 *
 * ⚠️ NOT ENFORCED on Bun 1.4.4: JSC has no per-VM heap ceiling, so Bun accepts
 * these values but does not limit allocation. Kept for API parity with Node's
 * worker_threads and for forward-compatibility if Bun gains enforcement
 * (upstream PR #32896). Do not rely on this for isolation today.
 */
export type ResourceLimitsConfig = {
  readonly maxOldGenerationSizeMb?: number;
  readonly maxYoungGenerationSizeMb?: number;
  readonly codeRangeSizeMb?: number;
};
/** Diagnostics config — zero-cost when disabled. sampleRate controls overhead. */
export type DiagnosticsConfig = {
  readonly enabled: boolean; readonly sampleRate?: number;
  readonly track?: {
    readonly actorLifetimes?: boolean; readonly startTimes?: boolean;
    readonly processLifetimes?: boolean; readonly writeQueueWait?: boolean;
    readonly writeQueueDepth?: boolean; readonly messageLatency?: boolean;
    readonly bufferUtilization?: boolean; readonly heartbeatIntervals?: boolean;
    readonly resourceCallLatency?: boolean; readonly authorizationEvents?: boolean;
    readonly inboxDepth?: boolean; readonly refCountHistory?: boolean;
  };
};
/** Supervisor config — core settings for actor system. */
export type SupervisorConfig = {
  /**
   * Worker budget for this supervisor node. One of 2, 4, 8, 16, or 32.
   * Defaults to the machine's usable parallelism rounded up to that set.
   */
  readonly maxActors?: MaxActors;
  /** Defaults to `{ poolSize: 8, boxSize: "1mb" }`. */
  readonly memory?: MemoryConfig;
  /** Node identity used in `ActorAddress.node`. Defaults to a generated id. */
  readonly node?: string;
  /** Default cluster for every actor spawned by this supervisor. */
  readonly cluster?: ClusterGroup;
  /** Capability enforcement — opt-in; default allows resource calls without caps. */
  readonly capabilities?: { readonly enforce?: boolean };
  /** Optional durable store enabling actor-scoped `ctx.state`. */
  readonly store?: Store;
  readonly resources?: ResourcesConfig; readonly timeouts?: TimeoutConfig;
  readonly strategy?: SupervisionStrategy; readonly retry?: RetryConfig;
  readonly diagnostics?: DiagnosticsConfig;
  /** Per-worker resourceLimits (Node parity). NOT enforced on Bun 1.4.4 — see ResourceLimitsConfig. */
  readonly resourceLimits?: ResourceLimitsConfig;
};

/** Supervisor — owns all actor refs, manages lifecycle, aggregates diagnostics. */
export type Supervisor = {
  readonly id: string;
  /** Node identity carried by every `ActorAddress` this supervisor produces. */
  readonly node: string;
  readonly spawn: (source: ActorSource, options?: ActorConfig) => ActorRef;
  /** Directed message by address — same `Result` semantics as `ctx.send`. */
  readonly send: (to: ActorRef | ActorAddress, msg: string, data?: unknown) => Promise<ActorSendResult>;
  /** Request/response over messaging: resolves with the reply message. */
  readonly request: (
    to: ActorRef | ActorAddress,
    msg: string,
    data?: unknown,
    options?: RequestOptions,
  ) => Promise<Result<Message, ActorErrorCode>>;
  /** One request per target; collect outcomes and optionally reduce locally. */
  readonly fanOut: <R = unknown>(
    targets: readonly (ActorRef | ActorAddress)[],
    msg: string,
    options?: FanOutOptions<R>,
  ) => Promise<FanOutReport<R>>;
  /** Cluster data cache access (requires a supervisor cluster). */
  readonly data: DataNamespace;
  readonly createGroup: (config: ActorGroupConfig) => ActorGroup;
  /** Accepts either the instance id or the routable address. */
  readonly terminateActor: (target: ActorId | ActorAddress) => void;
  readonly shutdown: () => Promise<void>;
  readonly subscribe: (fn: (msg: Message) => void) => () => void;
  readonly getDiagnostics: () => Result<SupervisorDiagnostics, string>;
};

/** Actor diagnostics — lifetime, heartbeats, message count, termination reason. */
export type ActorDiagnostics = {
  readonly id: ActorId; readonly lifetimeMs: number; readonly heartbeatCount: number;
  readonly lastHeartbeatAt: number; readonly messageCount: number; readonly terminationReason?: string;
};
/** Supervisor diagnostics — aggregate system health, memory pool, and optional detailed metrics. */
export type SupervisorDiagnostics = {
  readonly activeActors: number; readonly totalActorsSpawned: number; readonly totalActorsTerminated: number;
  readonly memoryPool: { readonly poolSize: number; readonly boxesInUse: number; readonly utilization: number };
  readonly actors: readonly ActorDiagnostics[];
  readonly writeQueueWait?: { readonly avgMs: number; readonly maxMs: number; readonly totalWaits: number };
  readonly writeQueueDepth?: { readonly avgDepth: number; readonly maxDepth: number; readonly totalSamples: number };
  readonly authorization?: { readonly granted: number; readonly denied: number };
  readonly inboxDepth?: { readonly maxDepth: number; readonly avgDepth: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
  readonly refCounts?: { readonly avgRefCount: number; readonly maxRefCount: number; readonly samples: ReadonlyArray<{ readonly boxIndex: number; readonly refCount: number }> };
  readonly processLifetimes?: { readonly avgMs: number; readonly maxMs: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
};

// Worker control messages
/** Worker init payload — sent once when worker thread starts. */
export type WorkerInitPayload = {
  readonly type: "INIT";
  readonly callback?: string;
  /** Absolute file path whose default export is the actor callback. */
  readonly file?: string;
  /** `memory` is always resolved to concrete numbers by the supervisor. */
  readonly config: {
    readonly memory: MemoryConfig; readonly timeouts?: TimeoutConfig;
    /** Present only for the hidden data actor. */
    readonly dataCache?: { readonly maxEntries?: number; readonly ttlMs?: number; readonly maxBytes?: number };
  };
  readonly actorId: ActorId;
  readonly address: ActorAddress;
  /** Cluster name inherited by children spawned from this worker. */
  readonly cluster?: string;
  /** Address of the supervisor's hidden data actor (Phase 8). */
  readonly dataActor?: ActorAddress;
};
/** Worker spawn payload — delivers the initial message to the actor body. */
export type WorkerSpawnPayload = { readonly type: "SPAWN"; readonly data: unknown };
/** Worker control messages — lifecycle management (INIT, SPAWN, TERMINATE). */
export type WorkerControlMessage = WorkerInitPayload | WorkerSpawnPayload | { readonly type: "TERMINATE" };

// Worker → Main messages
/** Worker sends Tier 1 signal/status message to subscribers. */
export type WorkerSendMessage = { readonly type: "SEND"; readonly msg: string; readonly data?: unknown };
/** Worker requests shared-memory box for Tier 2 data. `fmt` is the serialization format. */
export type WriteRequestMessage = { readonly type: "WRITE_REQUEST"; readonly msg: string; readonly fmt: FmtType; readonly data: Uint8Array; readonly share: ShareConfig };
/** Worker commits written data — makes box available to readers. */
export type CommitMessage = { readonly type: "COMMIT"; readonly lock: Lock };
/** Worker releases a read lock on a shared-memory box. */
export type ReleaseMessage = { readonly type: "RELEASE"; readonly lock: Lock };
/** Worker invokes a resource method on the main thread. */
export type ResourceRequestMessage = { readonly type: "RESOURCE_REQUEST"; readonly id: string; readonly resource: string; readonly method: string; readonly args: unknown };
/** Worker requests bi-directional link to another actor. */
export type LinkMessage = {
  readonly type: "LINK"; readonly address: ActorAddress;
  /** Set when a child actor initiates the link (parent worker owns the channel). */
  readonly fromId?: ActorId;
};
/** Worker requests uni-directional monitoring of another actor. */
export type MonitorMessage = {
  readonly type: "MONITOR"; readonly address: ActorAddress;
  readonly fromId?: ActorId;
};
/** Worker requests spawning a child actor. */
export type SpawnChildMessage = {
  readonly type: "SPAWN_CHILD"; readonly requestId: string;
  readonly callback: string; readonly config?: ActorConfig;
  /** Cluster name inherited from the spawning worker. */
  readonly cluster?: string;
};
/** Worker requests directed delivery to an address (Phase 3). */
export type SendToMessage = {
  readonly type: "SEND_TO"; readonly requestId: string;
  readonly to: ActorAddress; readonly msg: string; readonly data?: unknown;
};
/** Worker requests request/response with a target actor. */
export type RequestToMessage = {
  readonly type: "REQUEST"; readonly requestId: string;
  readonly to: ActorAddress; readonly msg: string; readonly data?: unknown;
  readonly timeoutMs?: number;
};
/** Worker replies to an inbound request message. */
export type ReplyMessage = { readonly type: "REPLY"; readonly id: string; readonly data?: unknown };
/** Supervisor resolves a worker's request. */
export type RequestResultMessage = {
  readonly type: "REQUEST_RESULT"; readonly requestId: string;
  readonly reply?: { readonly msg: string; readonly data?: unknown; readonly from: ActorAddress };
  readonly error?: ActorError;
};
/** Worker state operation (durable actor state). */
export type StateOpMessage = {
  readonly type: "STATE_OP"; readonly requestId: string;
  readonly op: "get" | "set" | "delete" | "keys";
  readonly key?: string;
  readonly value?: unknown;
};
/** Supervisor resolves a worker state operation. */
export type StateResultMessage = {
  readonly type: "STATE_RESULT"; readonly requestId: string;
  readonly value?: unknown;
  readonly keys?: readonly string[];
  readonly error?: ActorError;
};
/** Worker capability operation (share/transfer/extend). */
export type CapabilityOpMessage = {
  readonly type: "CAPABILITY_OP"; readonly requestId: string;
  readonly op: "share" | "transfer" | "extend";
  readonly capabilityId: string;
  readonly to?: ActorAddress;
  readonly constraints?: CapabilityConstraints;
};
/** Supervisor resolves a worker capability operation. */
export type CapabilityResultMessage = {
  readonly type: "CAPABILITY_RESULT"; readonly requestId: string;
  readonly capability?: Capability;
  readonly error?: ActorError;
};
/** Worker requests termination of a child actor. */
export type TerminateChildMessage = { readonly type: "TERMINATE_CHILD"; readonly childId: ActorId };
/** Worker delivers a message to a child actor's inbox (from parent worker via child.receive). */
export type ChildMessage = { readonly type: "CHILD_MESSAGE"; readonly childId: ActorId; readonly data: unknown };
/** Worker reports an error to the supervisor. */
export type WorkerErrorMessage = { readonly type: "ERROR"; readonly error: string };
/** Worker signals resource release (cleanup hook). */
export type ResourceReleaseMessage = { readonly type: "RESOURCE_RELEASE" };
/** Worker heartbeat — resets lease timer during CPU-intensive loops. */
export type HeartbeatMessage = { readonly type: "HEARTBEAT" };

// Main → Worker messages
/** Supervisor grants write lock for a shared-memory box. */
export type WriteGrantedMessage = { readonly type: "WRITE_GRANTED"; readonly lock: Lock };
/** Supervisor delivers a message to the worker's inbox. `fmt` is the serialization format. */
export type InboxMessage = { readonly type: "INBOX"; readonly handle: Lock; readonly from: ActorAddress; readonly msg: string; readonly fmt: FmtType };
/** Supervisor returns successful resource call result. */
export type ResourceResponseMessage = { readonly type: "RESOURCE_RESPONSE"; readonly id: string; readonly result: unknown };
/** Supervisor reports resource call failure. */
export type ResourceErrorMessage = { readonly type: "RESOURCE_ERROR"; readonly id: string; readonly error: string };
/** Supervisor confirms child actor was spawned. */
export type ChildSpawnedMessage = {
  readonly type: "CHILD_SPAWNED"; readonly requestId: string;
  readonly childId: ActorId; readonly address: ActorAddress;
};
/** Supervisor reports child actor spawn failure. */
export type ChildSpawnErrorMessage = { readonly type: "CHILD_SPAWN_ERROR"; readonly requestId: string; readonly error: string };
/** Supervisor resolves a directed send request. `error` absent = `Ok`. */
export type SendResultMessage = {
  readonly type: "SEND_RESULT"; readonly requestId: string; readonly error?: ActorError;
};

// Protocol unions
/** All messages sent from worker to main thread. */
export type WorkerToMainMessage =
  | WorkerSendMessage | WriteRequestMessage | CommitMessage | ReleaseMessage
  | ResourceRequestMessage | LinkMessage | MonitorMessage | SpawnChildMessage
  | TerminateChildMessage | ChildMessage | WorkerErrorMessage | ResourceReleaseMessage | HeartbeatMessage
  | SendToMessage | RequestToMessage | ReplyMessage | CapabilityOpMessage | StateOpMessage;
/** All messages sent from main thread to worker. */
export type MainToWorkerMessage =
  | WorkerInitPayload | WorkerSpawnPayload | { readonly type: "TERMINATE" }
  | { readonly type: "MSG"; readonly data: unknown }
  | WriteGrantedMessage | InboxMessage | ResourceResponseMessage | ResourceErrorMessage
  | ChildSpawnedMessage | ChildSpawnErrorMessage | HeartbeatMessage | SendResultMessage
  | RequestResultMessage | CapabilityResultMessage | StateResultMessage;

// Internal state
/** Internal actor state — mutable fields for lifecycle bookkeeping. */
export type InternalActorState = {
  readonly id: ActorId; readonly address: ActorAddress;
  readonly worker?: import("node:worker_threads").Worker;
  readonly config: ActorConfig; readonly createdAt: number;
  heartbeats: number; lastHeartbeatAt: number; messagesSent: number;
  readonly subscribers: Set<(msg: Message) => void>;
  readonly linkedActors: Set<ActorId>; readonly monitoredActors: Set<ActorId>;
  terminated: boolean; terminationReason?: string;
};

/**
 * Auto-sent settle notification — plain envelope (Result instances would not
 * survive worker postMessage cloning). Consume with match() on "task-settled".
 */
export type TaskSettled = {
  readonly name: string; readonly ok: boolean; readonly value?: unknown; readonly error?: string;
};

/** Pending resource request — bridges async worker request to main-thread handler. */
export type PendingResourceRequest = {
  readonly resolve: (value: unknown) => void; readonly reject: (error: string) => void;
  readonly timer: ReturnType<typeof setTimeout> | null;
};
/** Internal group state tracked by supervisor. */
export type GroupState = {
  readonly id: string; readonly config: ActorGroupConfig; readonly actorIds: ActorId[];
  readonly callbacks: Map<ActorId, { readonly callback: ActorSource; readonly config?: ActorConfig }>;
  readonly restartState: { restarts: number[] };
};

/** Diagnostics collector — abstracts metric backend (console, Prometheus, OTEL, etc.). */
export type DiagnosticsCollector = {
  /** Record actor start time for lifetime tracking */
  readonly recordActorStart: (id: ActorId) => void;
  /** Record actor heartbeat for interval tracking */
  readonly recordActorHeartbeat: (id: ActorId) => void;
  /** Record actor message send for latency tracking */
  readonly recordActorMessage: (id: ActorId) => void;
  /** Record actor termination with optional reason */
  readonly recordActorTermination: (id: ActorId, reason?: string) => void;
  /** Record write queue wait time — measures how long pending writes waited */
  readonly recordWriteQueueWait: (waitMs: number) => void;
  /** Record current write queue depth — tracks pending write requests */
  readonly recordWriteQueueDepth: (depth: number) => void;
  /** Record authorization event — tracks granted vs denied reads */
  readonly recordAuthorizationEvent: (granted: boolean) => void;
  /** Record per-actor inbox depth — tracks inbox queue sizes */
  readonly recordInboxDepth: (actorId: ActorId, depth: number) => void;
  /** Record box ref count — tracks reference counts for memory boxes */
  readonly recordRefCount: (boxIndex: number, refCount: number) => void;
  /** Record process lifetime — tracks worker thread uptime */
  readonly recordProcessLifetime: (actorId: ActorId, durationMs: number) => void;
  /** Record resource call duration — measures handler execution time */
  readonly recordResourceCall: (durationMs: number) => void;
  /** Build per-actor diagnostics snapshot from tracked data and state fallbacks */
  readonly buildActorDiagnostics: (id: ActorId, state: InternalActorState) => ActorDiagnostics;
  /** Build supervisor-level diagnostics snapshot with aggregate metrics */
  readonly buildSupervisorDiagnostics: (options: {
    readonly activeActors: number; readonly totalSpawned: number; readonly totalTerminated: number;
    readonly poolSize: number; readonly boxesInUse: number; readonly actors: readonly ActorDiagnostics[];
  }) => SupervisorDiagnostics;
};

// ============================================================================
// Vm — isolated subprocess for untrusted code (deliberately minimal)
// ============================================================================

/** Unique VM identifier. */
export type VmId = string;

/**
 * VmSelf — the callback's handle to talk back to the main process.
 * Mirrors ActorSelf ergonomics: `send("key", data)` → main receives { msg, data, from }.
 */
export type VmSelf = {
  readonly id: VmId;
  readonly emit: (msg: string, data?: unknown) => void;
};

/**
 * VmContext — minimal on purpose. No actors, no Tier 2, no resources.
 * Just cancellation and self-termination. Keeps the VM limited by design
 * so it is used only for what it is for: untrusted code.
 */
export type VmContext = {
  readonly isCancelled: boolean;
  readonly terminate: () => void;
  /**
   * Tag-dispatch on message objects — `match(msg, { tag: (m) => ..., _: (m) => ... })`.
   * Same helper as the bare-global `match`; on ctx so vm callbacks skip the import.
   */
  readonly match: MatchFn;
};

/**
 * VmCallback — runs inside the subprocess. Signature mirrors supervisor.spawn's
 * callback (self, msg, ctx) for ergonomic familiarity. `msg` is whatever was
 * sent via vm.send(); pattern-match it with match like the runtime.
 */
export type VmCallback = (self: VmSelf, msg: unknown, ctx: VmContext) => void | Promise<void>;

/** VM input — inline callback (default) or a file exporting a default handler. */
export type VmSource = VmCallback | FileSource;

/** Message delivered to vm.receive() subscribers — shape mirrors Message. */
export type VmMessage = {
  readonly msg: string;
  readonly data?: unknown;
  readonly from: VmId;
};

/**
 * Vm — handle to an isolated OS subprocess running untrusted code.
 * ⚠️ HEAVY: spawns a real subprocess (~50-100ms), own memory, data serialized
 * over IPC (no zero-copy). Prefer createSupervisor for normal workloads.
 */
export type Vm = {
  readonly id: VmId;
  /** Send a message into the VM — delivered to the callback as `msg`. */
  readonly send: (msg: unknown) => void;
  /** Subscribe to messages the callback sends via self.emit(). Returns unsubscribe. */
  readonly receive: (fn: (msg: VmMessage) => void) => () => void;
  /** Kill the subprocess. OS reclaims all its memory. */
  readonly close: () => Promise<void>;
};

// IPC protocol between main process and VM subprocess
/** Main → VM subprocess messages */
export type MainToVmMessage =
  | { readonly type: "INIT"; readonly vmId: VmId; readonly callback?: string; readonly file?: string }
  | { readonly type: "MSG"; readonly msg: unknown }
  | { readonly type: "CLOSE" };
/** VM subprocess → main messages */
export type VmToMainMessage =
  | { readonly type: "SEND"; readonly msg: string; readonly data?: unknown }
  | { readonly type: "READY" }
  | { readonly type: "ERROR"; readonly error: string }
  | { readonly type: "CLOSED" };

// ============================================================================
// Wasm — sandboxed WebAssembly isolate (JS default, Python, raw WASI/WASIX)
// ============================================================================

/** Unique WASM isolate identifier. */
export type WasmId = string;

/** Supported guest runtimes inside a WASM isolate. */
export type WasmRuntime = "js" | "python" | "binary";

/** Self handle inside a scripted WASM guest (mirrors VmSelf). */
export type WasmSelf = {
  readonly id: WasmId;
  readonly emit: (msg: string, data?: unknown) => void;
};

/** Context inside a scripted WASM guest (mirrors VmContext). */
export type WasmContext = {
  readonly isCancelled: boolean;
  readonly terminate: () => void;
  readonly match: MatchFn;
};

/** JS callback executed inside a WASM isolate (`runtime: "js"`). */
export type WasmCallback = (self: WasmSelf, msg: unknown, ctx: WasmContext) => void | Promise<void>;

/** Code input for `createWasm` — callback, inline code string, `.wasm` bytes, or `{ file }`. */
export type WasmSource = WasmCallback | string | Uint8Array | FileSource;

/** Message emitted by a WASM isolate (mirrors VmMessage). */
export type WasmMessage = {
  readonly msg: string;
  readonly data?: unknown;
  readonly from: WasmId;
};

/** Host-to-sandbox filesystem mount target. Copied into sandbox FS; opt-in `syncOnClose` writes back. */
export type WasmFsMount = string | {
  readonly path: string;
  /** When true, writes modified guest files back to host path on clean close(). Default: false. */
  readonly syncOnClose?: boolean;
};

/**
 * Explicit capability toggles for a WASM isolate. Everything is denied by default.
 * Opt in per permission only when guest code genuinely requires it.
 */
export type WasmPermissions = {
  /** Allow outbound network access (TCP/DNS). Default: false. */
  readonly network?: boolean;
  /**
   * Filesystem capability:
   * - `false` (default): virtual `/workspace` only, `wasm.fs` disabled.
   * - `true`: enable `wasm.fs` API against the sandbox's virtual FS.
   * - `Record<guestPath, hostPath | { path, syncOnClose? }>`: seed host files/dirs into sandbox FS and enable `wasm.fs`.
   */
  readonly fs?: boolean | Readonly<Record<string, WasmFsMount>>;
  /** Explicit environment variables exposed to the guest. Default: none (host env never inherited). */
  readonly env?: Readonly<Record<string, string>>;
};

/** Isolated virtual filesystem view exposed on `wasm.fs` when `permissions.fs` is enabled. */
export type WasmFileSystem = {
  readonly readFile: (path: string) => Promise<Uint8Array>;
  readonly readText: (path: string) => Promise<string>;
  readonly writeFile: (path: string, data: string | Uint8Array) => Promise<void>;
  readonly writeText: (path: string, text: string) => Promise<void>;
  readonly mkdir: (path: string, options?: { readonly recursive?: boolean }) => Promise<void>;
  readonly readDir: (path: string) => Promise<readonly { readonly name: string; readonly kind: "file" | "directory"; readonly size: number }[]>;
  readonly stat: (path: string) => Promise<{ readonly kind: "file" | "directory"; readonly size: number }>;
  readonly remove: (path: string, options?: { readonly recursive?: boolean }) => Promise<void>;
  readonly rename: (from: string, to: string) => Promise<void>;
};

/** Progressive options for `createWasm`. Omit for sensible locked-down defaults. */
export type WasmOptions = {
  /** Guest runtime. Defaults to `"js"`, or auto-inferred from `Uint8Array` / file extension. */
  readonly runtime?: WasmRuntime;
  /** Explicit sandbox permissions. Everything denied by default. */
  readonly permissions?: WasmPermissions;
  /** Virtual in-memory files mounted under `/workspace` at boot. */
  readonly files?: Readonly<Record<string, string | Uint8Array>>;
  /** Advanced: extra packages installed inside the sandbox environment. */
  readonly packages?: readonly string[];
  /** Advanced: override command name executed inside the sandbox. */
  readonly command?: string;
  /** Advanced: override arguments passed to the sandbox command. */
  readonly args?: readonly string[];
  /** Handler function name for scripted runtimes like Python (default: `"on_message"`). */
  readonly entry?: string;
  /** Optional per-message execution timeout in ms (kills isolate if exceeded). */
  readonly timeoutMs?: number;
  /** Startup readiness timeout in ms before closing isolate. Default: 15_000. */
  readonly startupTimeoutMs?: number;
  /** Max framed message size in bytes across stdio. Default: 1 MiB. */
  readonly maxFrameBytes?: number;
  /** Cache strategy for runtime packages: directory path, `"memory"`, or `false`. */
  readonly cache?: false | "memory" | string;
};

/** Handle to a sandboxed WebAssembly isolate (mirrors `Vm`). */
export type Wasm = {
  readonly id: WasmId;
  readonly runtime: WasmRuntime;
  /** Send a JSON-serializable message into the isolate (buffered until guest is ready). */
  readonly send: (msg: unknown) => void;
  /** Subscribe to messages emitted by the isolate. Returns unsubscribe function. */
  readonly receive: (fn: (msg: WasmMessage) => void) => () => void;
  /** Stop the isolate and release its sandbox resources. */
  readonly close: () => Promise<void>;
  /** Virtual sandbox filesystem — present only when `permissions.fs` is enabled. */
  readonly fs?: WasmFileSystem;
};

// Framed stdio protocol between host and WASM guest (mirrors MainToVmMessage / VmToMainMessage)
/** Host → WASM guest frames (JSON lines over stdin). */
export type MainToWasmMessage =
  | { readonly v: 1; readonly type: "INIT"; readonly id: WasmId }
  | { readonly v: 1; readonly type: "MSG"; readonly msg: unknown }
  | { readonly v: 1; readonly type: "CLOSE" };

/** WASM guest → host frames (`\x1e`-prefixed JSON lines over stdout). */
export type WasmToMainMessage =
  | { readonly v: 1; readonly type: "READY" }
  | { readonly v: 1; readonly type: "SEND"; readonly msg: string; readonly data?: unknown }
  | { readonly v: 1; readonly type: "ERROR"; readonly error: string }
  | { readonly v: 1; readonly type: "CLOSED" };