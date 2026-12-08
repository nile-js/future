import type { Err, Ok, Option, Result } from "slang-ts";
import type { Executor, SuperPromise, SuperPromiseOptions } from "slang-ts";
import type { MaxActors } from "./limits";

/** Unique actor identifier — string for debuggability and hash-map keys. */
export type ActorId = string;

/**
 * Routable actor identity — plain serializable data, never a process handle.
 * `node` identifies the runtime that owns the actor; `actor` is the stable
 * `ActorConfig.name` when set, else the instance id.
 */
export type ActorAddress = {
  /** Cluster scope — absent for unclustered actors. */
  readonly cluster?: string;
  readonly node: string;
  readonly actor: string;
};

/**
 * Stable string error categories aligned with slang-ts (`Fallible.category`).
 * Branch on `.category`; display `.error` (human-readable message).
 */
export type FutureErrorCategory =
  | "UNKNOWN_ADDRESS"
  | "ACTOR_STOPPED"
  | "UNKNOWN_NODE"
  | "TRANSPORT_FAILED"
  | "AUTH_FAILED"
  | "CLUSTER_MISMATCH"
  | "RATE_LIMITED"
  | "SEND_TIMEOUT"
  | "DATA_NOT_FOUND"
  | "STORE_UNAVAILABLE"
  | "DELIVERY_FAILED"
  | "POOL_EXHAUSTED"
  | "INVALID_INPUT"
  | "ISOLATE_CLOSED";

/** Structured failure detail kept on `.raw` and in fan-out entries. */
export type FutureError = {
  readonly category: FutureErrorCategory;
  readonly message: string;
};

/**
 * Standard fallible outcome across @nilejs/future.
 * - `.isOk` / `.isErr` narrow the slang-ts `Result`
 * - `.error` carries a human-readable message
 * - `.category` carries a stable UPPER_SNAKE_CASE category for branching
 * - `.raw` holds the diagnostic `{ category, message }` cause
 */
export type FutureResult<T> = Result<T, string> & {
  readonly category?: FutureErrorCategory;
  readonly raw?: FutureError;
};

// ============================================================================
// Clusters & remote transport
// ============================================================================

/** Address inside a cluster envelope — cluster is required on the wire. */
export type RemoteActorAddress = {
  readonly cluster: string;
  readonly node: string;
  readonly actor: string;
};

/** The single validated envelope used by every transport. */
export type RemoteEnvelope = {
  readonly v: 1;
  readonly kind: "send" | "request" | "reply";
  readonly id: string;
  readonly ts: number;
  readonly from: RemoteActorAddress;
  readonly to: RemoteActorAddress;
  readonly msg: string;
  readonly data?: unknown;
  /** Internal data-fetch timeout clamp. */
  readonly timeoutMs?: number;
  readonly sig: string;
};

// ============================================================================
// Capabilities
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
  ) => Promise<FutureResult<Capability>>;
  readonly transfer: (
    capability: Capability | string,
    to: ActorRef | ActorAddress,
  ) => Promise<FutureResult<void>>;
  readonly extend: (
    capability: Capability | string,
    constraints: CapabilityConstraints,
  ) => Promise<FutureResult<Capability>>;
};

// ============================================================================
// Distributed data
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
  readonly put: (value: unknown, options?: DataOptions) => Promise<FutureResult<DataRef>>;
  readonly get: (ref: DataRef) => Promise<FutureResult<unknown>>;
  readonly delete: (ref: DataRef) => Promise<FutureResult<void>>;
};

// ============================================================================
// Scheduler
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
  /** Run repeatedly on an interval (ms number or human duration string like `"500ms"`, `"5s"`, `"1m"`, `"1h"`). */
  readonly every: (interval: number | string, handler: () => void | Promise<void>) => ScheduledJob;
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
// Persistence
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
  readonly get: (key: string) => Promise<FutureResult<unknown>>;
  readonly set: (key: string, value: unknown) => Promise<FutureResult<void>>;
  readonly delete: (key: string) => Promise<FutureResult<void>>;
  readonly keys: () => Promise<FutureResult<readonly string[]>>;
};

// ============================================================================
// Messaging options & fan-out
// ============================================================================

/**
 * Delivery and execution policy for `send()`, inspired by `slang-ts`'s `superPromise`.
 */
export type SendPolicy = {
  /**
   * Maximum milliseconds allowed before timing out.
   * On local actors, VMs, and WASM isolates, stops the hung receiver if it does not
   * finish processing within `timeout` ms. On remote delivery, fails with `SEND_TIMEOUT`.
   */
  readonly timeout?: number;
  /** Number of retries after an initial delivery failure (`retry: 2` = up to 3 attempts total). */
  readonly retry?: number;
  /** Milliseconds to wait before sending and between retry attempts. */
  readonly delay?: number;
  /** Wait until this signal fires before sending (accepts `superPromise().done`, `createSignal()`, or any `AbortSignal`). */
  readonly defer?: AbortSignal;
};

/** Either a live actor handle or a serializable address. */
export type ActorTarget = ActorRef | ActorAddress;

/** Options for directed sends (`supervisor.send`, `ctx.send`). */
export type SendOptions = SendPolicy & {
  readonly to: ActorTarget;
};

/** Options for Tier 2 shared-memory writes (`ctx.write`). */
export type WriteOptions = {
  /** Encoding format. Inferred from `data` when omitted (`Uint8Array` → `"binary"`, `string` → `"string"`, else `"json"`). */
  readonly type?: FmtType;
  /** Access policy for readers. Defaults to `"owner"`. */
  readonly share?: ShareConfig;
};

/** Fan-out execution options (used with targets-first `fanOut(targets, msg, data?, options?)`). */
export type FanOutPolicy = {
  /** Per-target payload builder (overrides shared `data` when supplied). */
  readonly dataFor?: (target: ActorTarget, index: number) => unknown;
  /** Max concurrent dispatches. Defaults to `targets.length`; must be a positive integer. */
  readonly concurrency?: number;
};

/** Fan-out options — dispatches one message per target with bounded concurrency. */
export type FanOutOptions = FanOutPolicy & {
  readonly to: readonly ActorTarget[];
};

/** Per-target fan-out delivery outcome, identified by input index. */
export type FanOutEntry = {
  readonly index: number;
  readonly ok: boolean;
  readonly error?: FutureError;
};

/** Fan-out delivery report — never rejects for target failures. */
export type FanOutReport = {
  readonly results: readonly FanOutEntry[];
  readonly fulfilled: number;
  readonly failed: number;
};

export type ClusterTransportType = "socket" | "http";

export type ClusterListenConfig = { readonly port: number; readonly host?: string };

export type ClusterPeersConfig = Readonly<Record<string, string>>;

export type ClusterTransportConfig =
  | {
      readonly type: "socket";
      readonly listen?: ClusterListenConfig;
      /** node id -> ws://host:port */
      readonly peers?: ClusterPeersConfig;
    }
  | {
      readonly type: "http";
      readonly listen?: ClusterListenConfig;
      /** node id -> http://host:port */
      readonly peers?: ClusterPeersConfig;
    };

export type ClusterPolicies = {
  /** Default 1 MiB. Applies to outbound and inbound frames. */
  readonly maxMessageBytes?: number;
  readonly rateLimit?: { readonly perSecond: number; readonly burst: number };
  /** Addressable actor names in this cluster. Omit to allow all. */
  readonly allowActors?: readonly string[];
  /** Bounded JSON data cache served by each node. */
  readonly dataCache?: {
    readonly maxEntries?: number;
    readonly ttlMs?: number;
    readonly maxBytes?: number;
  };
};

export type ClusterConfig = {
  readonly name: string;
  /** Transport type (`"socket"` or `"http"`) or structured transport object. */
  readonly transport: ClusterTransportType | ClusterTransportConfig;
  /** Listener binding (shorthand when `transport` is `"socket"` or `"http"`). */
  readonly listen?: ClusterListenConfig;
  /** Peer node map (shorthand when `transport` is `"socket"` or `"http"`). */
  readonly peers?: ClusterPeersConfig;
  /** Shared cluster secret (top-level shorthand, >= 16 bytes). */
  readonly secret?: string;
  /** Shared cluster secret (structured form, >= 16 bytes). */
  readonly auth?: { readonly secret: string };
  readonly policies?: ClusterPolicies;
};

/** Resolved internal cluster config where transport and auth are always normalized. */
export type NormalizedClusterConfig = {
  readonly name: string;
  readonly transport: ClusterTransportConfig;
  readonly auth: { readonly secret: string };
  readonly policies?: ClusterPolicies;
};

/**
 * Handle returned by `createCluster`. Declare it on a supervisor, group,
 * or actor to bind communication to the cluster. Node-scoped.
 */
export type Cluster = {
  readonly name: string;
  readonly config: NormalizedClusterConfig;
  /** Resolves once the listener is bound; exposes the actual port when `port: 0`. */
  readonly ready: () => Promise<{ readonly port?: number }>;
  /** Force-close the cluster regardless of supervisors still bound to it. */
  readonly close: () => Promise<void>;
};

/** Internal runtime shape — created by `createCluster`. */
export type ClusterRuntime = Cluster & {
  readonly sendDirected: (params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
  }) => Promise<FutureResult<void>>;
  readonly onEnvelope: (fn: (envelope: RemoteEnvelope) => void) => () => void;
  /** Internal round-trip used by cluster data references. */
  readonly requestDirected: (params: {
    readonly from: ActorAddress;
    readonly to: ActorAddress;
    readonly msg: string;
    readonly data?: unknown;
    readonly timeoutMs: number;
  }) => Promise<FutureResult<RemoteEnvelope>>;
  /** Internal inbound handler used by cluster data references. */
  readonly onRequest: (
    handler: (
      envelope: RemoteEnvelope,
      reply: (data?: unknown) => void,
      fail: (error: FutureError) => void,
    ) => (() => void) | void,
  ) => () => void;
  /** Supervisor binding refcount; the listener closes when it reaches zero. */
  readonly retain: (node: string) => void;
  readonly release: () => Promise<void>;
};

/** Serialization format for shared-memory messages — determines encode/decode path. */
export type FmtType = "json" | "string" | "binary" | "cbor";

/** Lock on a shared-memory box. Epoch prevents use-after-free on recycled boxes. */
export type Lock = { readonly boxIndex: number; readonly epoch: number; readonly byteLength?: number };

/**
 * Share config — controls which actors can read a written message.
 * "owner" = writer + main-thread subscribers (default). "group" = same supervision group.
 * "linked" = actors linked to writer. Array = explicit allowlist.
 */
export type ShareConfig = "owner" | "group" | "linked" | readonly ActorId[];

/** BoxEntry — supervisor-side metadata per box. State machine: FREE -> WRITING -> READY -> FREE */
export type BoxEntry = {
  state: "FREE" | "WRITING" | "READY";
  from: ActorId;
  msg: string;
  type: FmtType;
  share: ShareConfig;
  refCount: number;
  expiresAt: number;
  writer: ActorId | null;
  readers: Set<ActorId>;
  epoch: number;
  byteLength: number;
};

/** InboxEntry — per-actor inbox item. Handle lets actor read SAB payload via ctx.read() or ctx.use(). */
export type InboxEntry = {
  readonly handle: Lock;
  readonly from: ActorAddress;
  readonly msg: string;
  readonly type: FmtType;
};

/**
 * Message — unified envelope for Tier 1 (inline JSON) and Tier 2 (shared-memory reference).
 * Tier 1: `data` present, `handle` absent. Tier 2: `handle` present, `data` absent.
 * Supervisor auto-injects `from`.
 */
export type Message<D = unknown> = {
  readonly msg: string;
  readonly type?: FmtType;
  readonly data?: D;
  readonly handle?: Lock;
  readonly from: ActorAddress;
  /** @internal Correlation id used only by the hidden cluster data actor. */
  readonly id?: string;
};

/** Fired when an actor finishes initializing and is ready to process messages. */
export type ActorStartEvent = {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly startedAt: number;
};

/** Fired when an actor exits or is stopped. */
export type ActorExitEvent = {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly reason: string;
  readonly exitedAt: number;
};

/** Fired when an actor encounters a runtime or handler error. */
export type ActorErrorEvent = {
  readonly id: ActorId;
  readonly address: ActorAddress;
  readonly error: string;
  readonly timestamp: number;
};

/**
 * Persistent actor/isolate pool & sidecar configuration.
 * - `true`: single persistent sidecar (`size: 1`) with bounded queue, `busy`/`idle`/`queue` events, and auto-replacement.
 * - `number`: warm pool of `N` identical persistent instances behind one handle.
 * - `PoolConfig`: fine-grained tuning over `size`, `maxQueue`, `timeout`, and `recycleAfter`.
 */
export type PoolConfig = {
  /** Number of warm persistent instances (default: 1 = persistent sidecar). */
  readonly size?: number;
  /** Maximum pending queued jobs before returning `Err("POOL_EXHAUSTED")` (default: `Math.max(100, size * 100)`). */
  readonly maxQueue?: number;
  /** Default per-job timeout in ms; stops & replaces only the hung slot (overridable per `receive()`). */
  readonly timeout?: number;
  /** Optional: cleanly recycle a slot after handling `N` jobs to bound long-running memory. */
  readonly recycleAfter?: number;
};

export type PoolOption = boolean | number | PoolConfig;

/** Live utilization and queue snapshot returned by `.stats()`. */
export type PoolStats = {
  readonly size: number;
  readonly busy: number;
  readonly idle: number;
  readonly queued: number;
  readonly maxQueue?: number;
  readonly completed: number;
  readonly replaced: number;
};

/** Event payload emitted for `"busy"`, `"idle"`, and `"queue"` events. */
export type PoolStateEvent = PoolStats & {
  readonly timestamp: number;
};

/** Events exposed via `.on(event, fn)` on `ActorRef` and `Supervisor`. */
export type ActorEventMap = {
  readonly msg: Message;
  readonly start: ActorStartEvent;
  readonly exit: ActorExitEvent;
  readonly error: ActorErrorEvent;
  readonly busy: PoolStateEvent;
  readonly idle: PoolStateEvent;
  readonly queue: PoolStateEvent;
};

export type ActorEventName = keyof ActorEventMap;

/** Fired when a VM or WASM isolate finishes initializing. */
export type IsolateStartEvent = {
  readonly id: string;
  readonly startedAt: number;
};

/** Fired when a VM or WASM isolate exits or is stopped. */
export type IsolateExitEvent = {
  readonly id: string;
  readonly reason: string;
  readonly exitedAt: number;
};

/** Fired when a VM or WASM isolate encounters a runtime or handler error. */
export type IsolateErrorEvent = {
  readonly id: string;
  readonly error: string;
  readonly timestamp: number;
};

export type VmEventMap = {
  readonly msg: VmMessage;
  readonly start: IsolateStartEvent;
  readonly exit: IsolateExitEvent;
  readonly error: IsolateErrorEvent;
  readonly busy: PoolStateEvent;
  readonly idle: PoolStateEvent;
  readonly queue: PoolStateEvent;
};

export type VmEventName = keyof VmEventMap;

export type WasmEventMap = {
  readonly msg: WasmMessage;
  readonly start: IsolateStartEvent;
  readonly exit: IsolateExitEvent;
  readonly error: IsolateErrorEvent;
  readonly busy: PoolStateEvent;
  readonly idle: PoolStateEvent;
  readonly queue: PoolStateEvent;
};

export type WasmEventName = keyof WasmEventMap;

/**
 * ActorSelf — actor-side handle inside a handler callback.
 * `send` pushes messages OUT (broadcast to `on("msg")` listeners or directed via `{ to }`).
 * `receive` pushes a message WITHIN this actor's own mailbox.
 */
export type ActorSelf = {
  readonly send: {
    /** Directed delivery OUT to another actor (`send(target, msg, data?, policy?)`). */
    (target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
    /** Broadcast OUT to `on("msg")` listeners. */
    (msg: string, data?: unknown): FutureResult<void>;
    /** Directed delivery OUT using `{ to, ...policy }`. */
    (msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  };
  readonly receive: (msg: string, data?: unknown) => FutureResult<void>;
  readonly id: ActorId;
  readonly address: ActorAddress;
};

/** ChainableReader — lazy decoder for Tier 2 shared memory. */
export type ChainableReader = {
  readonly json: () => unknown;
  readonly string: () => string;
  readonly binary: () => Uint8Array;
  readonly cbor: () => unknown;
  readonly raw: () => Uint8Array;
};

/** FormatUtils — encoding/decoding on `ctx.fmt`. Typed alloc sub-methods create heap buffers. */
export type FormatUtils = {
  readonly from: (data: string | object | Uint8Array) => Uint8Array;
  readonly encode: (data: unknown) => Uint8Array;
  readonly decode: (buffer: Uint8Array) => unknown;
  readonly json: { readonly encode: (obj: unknown) => Uint8Array; readonly decode: (buf: Uint8Array) => unknown };
  readonly string: { readonly encode: (str: string) => Uint8Array; readonly decode: (buf: Uint8Array) => string };
  readonly cbor: { readonly encode: (data: unknown) => Uint8Array; readonly decode: (buf: Uint8Array) => unknown };
  readonly alloc: ((size: number) => Uint8Array) & {
    readonly u8: (length: number) => Uint8Array;
    readonly i8: (length: number) => Int8Array;
    readonly u16: (length: number) => Uint16Array;
    readonly i16: (length: number) => Int16Array;
    readonly u32: (length: number) => Uint32Array;
    readonly i32: (length: number) => Int32Array;
    readonly u64: (length: number) => BigUint64Array;
    readonly i64: (length: number) => BigInt64Array;
    readonly f32: (length: number) => Float32Array;
    readonly f64: (length: number) => Float64Array;
  };
};

/**
 * ActorContext — actor's runtime tools.
 * Universal `fn(msg, data?, options?)` shape for `send`, `fanOut`, and `write`.
 */
export type ActorContext = {
  /**
   * Write a Tier 2 shared-memory payload. Auto-infers `type` from `data` and
   * encodes plain objects/strings automatically (`Uint8Array` writes raw bytes).
   */
  readonly write: (msg: string, data: unknown, options?: WriteOptions) => Promise<FutureResult<Lock>>;
  /** Read a Tier 2 payload zero-copy. Call `ctx.release(msg.handle)` when done, or prefer `ctx.use`. */
  readonly read: (msg: Message) => ChainableReader | null;
  /** Release a Tier 2 shared-memory handle. */
  readonly release: (handle: Lock) => void;
  /** Scoped Tier 2 read: reads `msg`, invokes `fn(reader)`, and always releases the handle afterward. */
  readonly use: <R>(msg: Message, fn: (reader: ChainableReader) => R) => FutureResult<R>;
  readonly heartbeat: () => void;
  readonly resources: Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>>;
  readonly link: (actor: ActorRef | ActorAddress) => void;
  readonly monitor: (actor: ActorRef | ActorAddress) => void;
  /**
   * Directed Tier 1 delivery to another actor.
   * Prefer `ctx.send(target, msg, data?, policy?)`; legacy `ctx.send(msg, data, { to, ...policy })` also works.
   */
  readonly send: {
    (target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
    (msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  };
  /**
   * Dispatch one message across many actors with bounded concurrency.
   * Prefer `ctx.fanOut(targets, msg, data?, options?)`; legacy `ctx.fanOut(msg, data, { to, ... })` also works.
   */
  readonly fanOut: {
    (targets: readonly ActorTarget[], msg: string, data?: unknown, options?: FanOutPolicy): Promise<FanOutReport>;
    (msg: string, data: unknown, options: FanOutOptions): Promise<FanOutReport>;
  };
  /** Capability share/transfer/extend for this actor's held capabilities. */
  readonly capabilities: CapabilityNamespace;
  /** Cluster data cache access (refs travel in messages; values are JSON). */
  readonly data: DataNamespace;
  /** Durable actor state (requires `SupervisorConfig.store`). */
  readonly state: StateNamespace;
  readonly spawn: (source: ActorSource) => Promise<ActorRef>;
  /** Stop this actor immediately and release its resources. */
  readonly stop: () => void;
  readonly isCancelled: boolean;
  readonly fmt: FormatUtils;
  /** Start (or replace) a named owned computation. Settle arrives as `task-settled` message. */
  readonly task: <T>(name: string, executor: Executor<T>, options?: SuperPromiseOptions) => SuperPromise<T>;
  /** Stop a named owned task. Returns true when a running task was stopped. */
  readonly stopTask: (name: string) => boolean;
  /** Unified pattern matcher for `Result`, `Option`, and `Message`. */
  readonly match: MatchFn;
};

/** Handler map for message `match` — string keys dispatch on `msg.msg`, `_` is required fallback. */
export type MatchHandlers<M = unknown> = {
  readonly [tag: string]: (msg: M) => unknown;
  readonly _: (msg: M) => unknown;
};

/** Union of a `match` handler map's return types. */
export type MatchReturn<M, P extends MatchHandlers<M>> = {
  [K in keyof P]: P[K] extends (msg: M) => infer R ? R : never;
}[keyof P];

type SomeLike<T> = { readonly type: "Some"; readonly value: T; readonly isSome: true; readonly isNone: false };
type NoneLike = { readonly type: "None"; readonly isSome: false; readonly isNone: true };

/** Unified `match` signature: dispatches on `Result`, `Option`, or `Message`. */
export type MatchFn = {
  <T, E, R>(
    value: Result<T, E>,
    handlers: { readonly Ok: ((v: Ok<T>) => R) | (() => R); readonly Err: ((e: Err<E>) => R) | (() => R) },
  ): R;
  <T, R>(
    value: Option<T>,
    handlers: { readonly Some: ((v: SomeLike<T>) => R) | (() => R); readonly None: ((v: NoneLike) => R) | (() => R) },
  ): R;
  <M, P extends MatchHandlers<M>>(msg: M, handlers: P): MatchReturn<M, P>;
};

/**
 * File-based handler source — pass `{ file: "./path/to/handler.ts" }` anywhere
 * an actor, VM, or WASM isolate accepts code.
 */
export type FileSource = { readonly file: string };

/** Actor body. Runs in its own worker thread; `msg` is typed as `Message`. */
export type ActorCallback = (self: ActorSelf, msg: Message, ctx: ActorContext) => void | Promise<void>;

/** Actor input — inline callback (default), stringified handler source, or `{ file }`. */
export type ActorSource = ActorCallback | string | FileSource;

/** ActorRef — main-thread handle to a running actor (or pooled/sidecar actor). */
export type ActorRef = {
  readonly id: ActorId;
  readonly address: ActorAddress;
  /** Deliver a message INTO this actor. Sync by default; returns a promise when a `SendPolicy` is passed. */
  readonly receive: {
    (msg: string, data?: unknown): FutureResult<void>;
    (msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  };
  /** React to actor events (`"msg"`, `"start"`, `"busy"`, `"idle"`, `"queue"`, `"exit"`, `"error"`). */
  readonly on: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void) => () => void;
  /** Live utilization and queue snapshot. */
  readonly stats: () => PoolStats;
  /** Stop this actor (or all pooled slots) immediately and release its resources. */
  readonly stop: () => Promise<void>;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
  /** Scoped Tier 2 read: reads `msg`, invokes `fn(reader)`, and always releases the handle. */
  readonly use: <R>(msg: Message, fn: (reader: ChainableReader) => R) => FutureResult<R>;
  readonly getDiagnostics: () => FutureResult<ActorDiagnostics>;
  readonly link: (other: ActorRef | ActorAddress) => void;
  readonly monitor: (other: ActorRef | ActorAddress) => void;
};

/**
 * Per-actor config. `name` is both the timeout-override key and the routable
 * address component — unique per supervisor and preserved across restarts.
 */
export type ActorConfig = {
  readonly name?: string;
  readonly timeoutMs?: number;
  /** Optional persistent sidecar (`true`) or warm actor pool (`4` or `PoolConfig`). */
  readonly pool?: PoolOption;
  /** Cluster override for this actor (falls back to group/supervisor binding). */
  readonly cluster?: Cluster;
  /** Initial capabilities held by this actor (enforced when configured). */
  readonly capabilities?: readonly Capability[];
  /** @internal Framework-owned actors (data cache) bypass the maxActors budget. */
  readonly internal?: boolean;
};

/** Options for standalone `createActor(source, options?)` without manually creating a supervisor. */
export type CreateActorOptions = ActorConfig & {
  /** Optional Tier 2 shared-memory pool sizing (defaults to minimal 2x64KB for standalone actors). */
  readonly memory?: MemoryConfig;
  /** Optional host resources scoped to this standalone actor. */
  readonly resources?: ResourcesConfig;
  /** Optional durable key-value store enabling `ctx.state`. */
  readonly store?: Store;
  /** Optional node identity used in `actor.address.node`. */
  readonly node?: string;
};

/** Strategy — controls failure blast radius: one-for-one, one-for-all, rest-for-one. */
export type SupervisionStrategy = "one-for-one" | "one-for-all" | "rest-for-one";

/** Retry backoff — prevents thundering herd on rapid failures. */
export type RetryConfig = {
  readonly max: number;
  readonly backoff: "exponential" | "linear" | "fixed";
  readonly delayMs?: number;
};

/** Actor group config — isolates supervision policies per group. */
export type ActorGroupConfig = {
  readonly strategy: SupervisionStrategy;
  readonly retry?: RetryConfig;
  /** Cluster inherited by every actor in this supervision group. */
  readonly cluster?: Cluster;
};

/** Actor group — scoped spawn/stop with shared supervision policy. */
export type ActorGroup = {
  readonly id: string;
  readonly spawn: (source: ActorSource, options?: ActorConfig) => ActorRef;
  readonly stopAll: () => void;
  readonly read: (msg: Message) => ChainableReader | null;
  readonly release: (handle: Lock) => void;
  readonly use: <R>(msg: Message, fn: (reader: ChainableReader) => R) => FutureResult<R>;
};

/** Resource method config — optional Zod schemas enforce contracts at boundaries. */
export type ResourceMethodConfig = {
  readonly input?: import("zod").ZodType;
  readonly output?: import("zod").ZodType;
  readonly handler: (args: unknown) => unknown | Promise<unknown>;
};

/** Shorthand plain-function resource method (no schema boilerplate). */
export type ResourceMethodHandler = (args: unknown) => unknown | Promise<unknown>;

/** Resource config — method configs/handlers plus optional `release` cleanup hook. */
export type ResourceConfig = {
  readonly [method: string]: ResourceMethodConfig | ResourceMethodHandler | (() => void | Promise<void>) | undefined;
  readonly release?: () => void | Promise<void>;
};

/** Resources config — centralizes resource definitions for the supervisor. */
export type ResourcesConfig = { readonly [resourceName: string]: ResourceConfig };

/** Memory config — poolSize/boxSize tradeoff: concurrency vs memory overhead. */
export type MemoryConfig = { readonly poolSize: number; readonly boxSize: string | number };

/** Timeout config — lease prevents indefinite resource holding. */
export type TimeoutConfig = { readonly defaultLeaseMs: number; readonly actorTimeouts?: Record<string, number> };

/** Per-worker heap caps (Node-compatible surface; not enforced on Bun 1.4). */
export type ResourceLimitsConfig = {
  readonly maxOldGenerationSizeMb?: number;
  readonly maxYoungGenerationSizeMb?: number;
  readonly codeRangeSizeMb?: number;
};

/** Diagnostics config — zero-cost when disabled. `sampleRate` controls overhead. */
export type DiagnosticsConfig = {
  readonly enabled: boolean;
  readonly sampleRate?: number;
  readonly track?: {
    readonly actorLifetimes?: boolean;
    readonly startTimes?: boolean;
    readonly processLifetimes?: boolean;
    readonly writeQueueWait?: boolean;
    readonly writeQueueDepth?: boolean;
    readonly messageLatency?: boolean;
    readonly bufferUtilization?: boolean;
    readonly heartbeatIntervals?: boolean;
    readonly resourceCallLatency?: boolean;
    readonly authorizationEvents?: boolean;
    readonly inboxDepth?: boolean;
    readonly refCountHistory?: boolean;
  };
};

/** Supervisor config — core settings for an actor node. */
export type SupervisorConfig = {
  /** Worker budget for this supervisor node (2, 4, 8, 16, or 32). */
  readonly maxActors?: MaxActors;
  /** Defaults to `{ poolSize: 8, boxSize: "1mb" }`. */
  readonly memory?: MemoryConfig;
  /** Node identity used in `ActorAddress.node`. Defaults to a generated id. */
  readonly node?: string;
  /** Default cluster for every actor spawned by this supervisor. */
  readonly cluster?: Cluster;
  /** Capability enforcement — opt-in; default allows resource calls without caps. */
  readonly capabilities?: { readonly enforce?: boolean };
  /** Optional durable store enabling actor-scoped `ctx.state`. */
  readonly store?: Store;
  readonly resources?: ResourcesConfig;
  readonly timeouts?: TimeoutConfig;
  readonly strategy?: SupervisionStrategy;
  readonly retry?: RetryConfig;
  readonly diagnostics?: DiagnosticsConfig;
  readonly resourceLimits?: ResourceLimitsConfig;
};

/** Supervisor — owns actor refs, manages lifecycle, routes messages, aggregates diagnostics. */
export type Supervisor = {
  readonly id: string;
  /** Node identity carried by every `ActorAddress` this supervisor produces. */
  readonly node: string;
  readonly spawn: (source: ActorSource, options?: ActorConfig) => ActorRef;
  /**
   * Directed message delivery.
   * Prefer `supervisor.send(target, msg, data?, policy?)`; legacy `supervisor.send(msg, data, { to, ...policy })` also works.
   */
  readonly send: {
    (target: ActorTarget, msg: string, data?: unknown, policy?: SendPolicy): Promise<FutureResult<void>>;
    (msg: string, data: unknown, options: SendOptions): Promise<FutureResult<void>>;
  };
  /**
   * Dispatch one message across many actors with bounded concurrency.
   * Prefer `supervisor.fanOut(targets, msg, data?, options?)`; legacy `supervisor.fanOut(msg, data, { to, ... })` also works.
   */
  readonly fanOut: {
    (targets: readonly ActorTarget[], msg: string, data?: unknown, options?: FanOutPolicy): Promise<FanOutReport>;
    (msg: string, data: unknown, options: FanOutOptions): Promise<FanOutReport>;
  };
  /** Scoped Tier 2 read for messages received on `supervisor.on("msg", ...)`. Always releases the handle. */
  readonly use: <R>(msg: Message, fn: (reader: ChainableReader) => R) => FutureResult<R>;
  /** Cluster data cache access (requires a supervisor cluster). */
  readonly data: DataNamespace;
  readonly createGroup: (config: ActorGroupConfig) => ActorGroup;
  /** Stop an actor by instance id or routable address. */
  readonly stop: (target: ActorId | ActorAddress | ActorRef) => void;
  readonly shutdown: () => Promise<void>;
  /** React to events (`"msg"`, `"start"`, `"exit"`, `"error"`) from any actor on this supervisor. */
  readonly on: <K extends ActorEventName>(event: K, fn: (payload: ActorEventMap[K]) => void) => () => void;
  readonly getDiagnostics: () => FutureResult<SupervisorDiagnostics>;
};

/** Actor diagnostics — lifetime, heartbeats, message count, stop reason. */
export type ActorDiagnostics = {
  readonly id: ActorId;
  readonly lifetimeMs: number;
  readonly heartbeatCount: number;
  readonly lastHeartbeatAt: number;
  readonly messageCount: number;
  readonly terminationReason?: string;
};

/** Supervisor diagnostics — aggregate system health, memory pool, and optional metrics. */
export type SupervisorDiagnostics = {
  readonly activeActors: number;
  readonly totalActorsSpawned: number;
  readonly totalActorsTerminated: number;
  readonly memoryPool: { readonly poolSize: number; readonly boxesInUse: number; readonly utilization: number };
  readonly actors: readonly ActorDiagnostics[];
  readonly writeQueueWait?: { readonly avgMs: number; readonly maxMs: number; readonly totalWaits: number };
  readonly writeQueueDepth?: { readonly avgDepth: number; readonly maxDepth: number; readonly totalSamples: number };
  readonly authorization?: { readonly granted: number; readonly denied: number };
  readonly inboxDepth?: { readonly maxDepth: number; readonly avgDepth: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
  readonly refCounts?: { readonly avgRefCount: number; readonly maxRefCount: number; readonly samples: ReadonlyArray<{ readonly boxIndex: number; readonly refCount: number }> };
  readonly processLifetimes?: { readonly avgMs: number; readonly maxMs: number; readonly perActor: ReadonlyArray<[ActorId, number]> };
};

// ============================================================================
// Internal worker protocol
// ============================================================================

export type WorkerInitPayload = {
  readonly type: "INIT";
  readonly callback?: string;
  readonly file?: string;
  readonly config: {
    readonly memory: MemoryConfig;
    readonly timeouts?: TimeoutConfig;
    readonly dataCache?: { readonly maxEntries?: number; readonly ttlMs?: number; readonly maxBytes?: number };
  };
  readonly actorId: ActorId;
  /** Numeric actor id stored in the SAB slot table for crash-safe fast-path write recovery. */
  readonly actorNumId?: number;
  readonly address: ActorAddress;
  readonly cluster?: string;
  readonly dataActor?: ActorAddress;
};
export type WorkerSpawnPayload = { readonly type: "SPAWN"; readonly data: unknown };
export type WorkerControlMessage = WorkerInitPayload | WorkerSpawnPayload | { readonly type: "TERMINATE" };

export type WorkerSendMessage = { readonly type: "SEND"; readonly msg: string; readonly data?: unknown };
export type WriteRequestMessage = { readonly type: "WRITE_REQUEST"; readonly msg: string; readonly fmt: FmtType; readonly share: ShareConfig };
export type CommitMessage = { readonly type: "COMMIT"; readonly lock: Lock; readonly byteLength?: number };
export type FastCommitMessage = {
  readonly type: "FAST_COMMIT";
  readonly lock: Lock;
  readonly msg: string;
  readonly fmt: FmtType;
  readonly share: ShareConfig;
};
export type ReleaseMessage = { readonly type: "RELEASE"; readonly lock: Lock };
export type ResourceRequestMessage = { readonly type: "RESOURCE_REQUEST"; readonly id: string; readonly resource: string; readonly method: string; readonly args: unknown };
export type LinkMessage = { readonly type: "LINK"; readonly address: ActorAddress; readonly fromId?: ActorId };
export type MonitorMessage = { readonly type: "MONITOR"; readonly address: ActorAddress; readonly fromId?: ActorId };
export type SpawnChildMessage = {
  readonly type: "SPAWN_CHILD";
  readonly requestId: string;
  readonly callback?: string;
  readonly file?: string;
  readonly config?: ActorConfig;
  readonly cluster?: string;
};
export type SendToMessage = {
  readonly type: "SEND_TO";
  readonly requestId: string;
  readonly to: ActorAddress;
  readonly msg: string;
  readonly data?: unknown;
  readonly timeoutMs?: number;
};
/** @internal Used only by hidden data actor operations. */
export type RequestToMessage = {
  readonly type: "REQUEST";
  readonly requestId: string;
  readonly to: ActorAddress;
  readonly msg: string;
  readonly data?: unknown;
  readonly timeoutMs?: number;
};
/** @internal Used only by hidden data actor replies. */
export type ReplyMessage = { readonly type: "REPLY"; readonly id: string; readonly data?: unknown };
/** @internal Used only by hidden data actor operations. */
export type RequestResultMessage = {
  readonly type: "REQUEST_RESULT";
  readonly requestId: string;
  readonly reply?: { readonly msg: string; readonly data?: unknown; readonly from: ActorAddress };
  readonly error?: FutureError;
};
export type StateOpMessage = {
  readonly type: "STATE_OP";
  readonly requestId: string;
  readonly op: "get" | "set" | "delete" | "keys";
  readonly key?: string;
  readonly value?: unknown;
};
export type StateResultMessage = {
  readonly type: "STATE_RESULT";
  readonly requestId: string;
  readonly value?: unknown;
  readonly keys?: readonly string[];
  readonly error?: FutureError;
};
export type CapabilityOpMessage = {
  readonly type: "CAPABILITY_OP";
  readonly requestId: string;
  readonly op: "share" | "transfer" | "extend";
  readonly capabilityId: string;
  readonly to?: ActorAddress;
  readonly constraints?: CapabilityConstraints;
};
export type CapabilityResultMessage = {
  readonly type: "CAPABILITY_RESULT";
  readonly requestId: string;
  readonly capability?: Capability;
  readonly error?: FutureError;
};
export type TerminateChildMessage = { readonly type: "TERMINATE_CHILD"; readonly childId: ActorId };
export type ChildMessage = { readonly type: "CHILD_MESSAGE"; readonly childId: ActorId; readonly data: unknown };
export type WorkerErrorMessage = { readonly type: "ERROR"; readonly error: string };
export type ResourceReleaseMessage = { readonly type: "RESOURCE_RELEASE" };
export type HeartbeatMessage = { readonly type: "HEARTBEAT" };

export type WriteGrantedMessage = { readonly type: "WRITE_GRANTED"; readonly lock: Lock };
export type InboxMessage = { readonly type: "INBOX"; readonly handle: Lock; readonly from: ActorAddress; readonly msg: string; readonly fmt: FmtType };
export type ResourceResponseMessage = { readonly type: "RESOURCE_RESPONSE"; readonly id: string; readonly result: unknown };
export type ResourceErrorMessage = { readonly type: "RESOURCE_ERROR"; readonly id: string; readonly error: string };
export type ChildSpawnedMessage = { readonly type: "CHILD_SPAWNED"; readonly requestId: string; readonly childId: ActorId; readonly address: ActorAddress };
export type ChildSpawnErrorMessage = { readonly type: "CHILD_SPAWN_ERROR"; readonly requestId: string; readonly error: string };
export type SendResultMessage = { readonly type: "SEND_RESULT"; readonly requestId: string; readonly error?: FutureError };

export type WorkerToMainMessage =
  | WorkerSendMessage | WriteRequestMessage | CommitMessage | FastCommitMessage | ReleaseMessage
  | ResourceRequestMessage | LinkMessage | MonitorMessage | SpawnChildMessage
  | TerminateChildMessage | ChildMessage | WorkerErrorMessage | ResourceReleaseMessage | HeartbeatMessage
  | SendToMessage | RequestToMessage | ReplyMessage | CapabilityOpMessage | StateOpMessage
  | { readonly type: "READY" }
  | { readonly type: "MSG_DONE"; readonly ackId: string };

export type MainToWorkerMessage =
  | WorkerInitPayload | WorkerSpawnPayload | { readonly type: "TERMINATE" }
  | { readonly type: "MSG"; readonly data: unknown; readonly ackId?: string }
  | WriteGrantedMessage | InboxMessage | ResourceResponseMessage | ResourceErrorMessage
  | ChildSpawnedMessage | ChildSpawnErrorMessage | HeartbeatMessage | SendResultMessage
  | RequestResultMessage | CapabilityResultMessage | StateResultMessage;

export type InternalActorState = {
  readonly id: ActorId;
  readonly numericId?: number;
  readonly address: ActorAddress;
  readonly worker?: import("node:worker_threads").Worker;
  readonly config: ActorConfig;
  readonly createdAt: number;
  started: boolean;
  startedAt?: number;
  heartbeats: number;
  lastHeartbeatAt: number;
  messagesSent: number;
  readonly subscribers: Set<(msg: Message) => void>;
  readonly startListeners: Set<(ev: ActorStartEvent) => void>;
  readonly exitListeners: Set<(ev: ActorExitEvent) => void>;
  readonly errorListeners: Set<(ev: ActorErrorEvent) => void>;
  readonly linkedActors: Set<ActorId>;
  readonly monitoredActors: Set<ActorId>;
  terminated: boolean;
  terminationReason?: string;
};

/** Settle notification delivered to an actor when an owned `ctx.task` finishes. */
export type TaskSettled = {
  readonly name: string;
  readonly ok: boolean;
  readonly value?: unknown;
  readonly error?: string;
};

export type PendingResourceRequest = {
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: string) => void;
  readonly timer: ReturnType<typeof setTimeout> | null;
};

export type GroupState = {
  readonly id: string;
  readonly config: ActorGroupConfig;
  readonly actorIds: ActorId[];
  readonly callbacks: Map<ActorId, { readonly callback: ActorSource; readonly config?: ActorConfig }>;
  readonly restartState: { restarts: number[] };
};

export type DiagnosticsCollector = {
  readonly recordActorStart: (id: ActorId) => void;
  readonly recordActorHeartbeat: (id: ActorId) => void;
  readonly recordActorMessage: (id: ActorId) => void;
  readonly recordActorTermination: (id: ActorId, reason?: string) => void;
  readonly recordWriteQueueWait: (waitMs: number) => void;
  readonly recordWriteQueueDepth: (depth: number) => void;
  readonly recordAuthorizationEvent: (granted: boolean) => void;
  readonly recordInboxDepth: (actorId: ActorId, depth: number) => void;
  readonly recordRefCount: (boxIndex: number, refCount: number) => void;
  readonly recordProcessLifetime: (actorId: ActorId, durationMs: number) => void;
  readonly recordResourceCall: (durationMs: number) => void;
  readonly buildActorDiagnostics: (id: ActorId, state: InternalActorState) => ActorDiagnostics;
  readonly buildSupervisorDiagnostics: (options: {
    readonly activeActors: number;
    readonly totalSpawned: number;
    readonly totalTerminated: number;
    readonly poolSize: number;
    readonly boxesInUse: number;
    readonly actors: readonly ActorDiagnostics[];
  }) => SupervisorDiagnostics;
};

// ============================================================================
// Vm — isolated OS subprocess (mirrors ActorRef handle verbs)
// ============================================================================

export type VmId = string;

export type VmSelf = {
  readonly id: VmId;
  readonly send: (msg: string, data?: unknown) => FutureResult<void>;
  readonly receive: (msg: string, data?: unknown) => FutureResult<void>;
};

export type VmContext = {
  readonly isCancelled: boolean;
  readonly stop: () => void;
  readonly match: MatchFn;
};

export type VmMessage<D = unknown> = {
  readonly msg: string;
  readonly data?: D;
  readonly from: VmId;
};

export type VmCallback = (self: VmSelf, msg: VmMessage, ctx: VmContext) => void | Promise<void>;

export type VmSource = VmCallback | string | FileSource;

export type VmOptions = {
  /** Optional persistent sidecar (`true`) or warm VM pool (`2` or `PoolConfig`). */
  readonly pool?: PoolOption;
};

export type Vm = {
  readonly id: VmId;
  /** Deliver a message INTO the VM. Sync by default; returns a promise when a `SendPolicy` is passed. */
  readonly receive: {
    (msg: string, data?: unknown): FutureResult<void>;
    (msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  };
  /** React to VM events (`"msg"`, `"start"`, `"busy"`, `"idle"`, `"queue"`, `"exit"`, `"error"`). */
  readonly on: <K extends VmEventName>(event: K, fn: (payload: VmEventMap[K]) => void) => () => void;
  /** Live utilization and queue snapshot. */
  readonly stats: () => PoolStats;
  /** Stop the subprocess (or all pooled slots) and reclaim OS memory. */
  readonly stop: () => Promise<void>;
};

export type MainToVmMessage =
  | { readonly type: "INIT"; readonly vmId: VmId; readonly callback?: string; readonly file?: string }
  | { readonly type: "MSG"; readonly msg: VmMessage; readonly ackId?: string }
  | { readonly type: "CLOSE" };

export type VmToMainMessage =
  | { readonly type: "SEND"; readonly msg: string; readonly data?: unknown }
  | { readonly type: "MSG_DONE"; readonly ackId: string }
  | { readonly type: "READY" }
  | { readonly type: "ERROR"; readonly error: string }
  | { readonly type: "CLOSED" };

// ============================================================================
// Wasm — sandboxed WebAssembly isolate (mirrors ActorRef & Vm handle verbs)
// ============================================================================

export type WasmId = string;
export type WasmRuntime = "js" | "python" | "binary";

export type WasmSelf = {
  readonly id: WasmId;
  readonly send: (msg: string, data?: unknown) => FutureResult<void>;
  readonly receive: (msg: string, data?: unknown) => FutureResult<void>;
};

export type WasmContext = {
  readonly isCancelled: boolean;
  readonly stop: () => void;
  readonly match: MatchFn;
};

export type WasmMessage<D = unknown> = {
  readonly msg: string;
  readonly data?: D;
  readonly from: WasmId;
};

export type WasmCallback = (self: WasmSelf, msg: WasmMessage, ctx: WasmContext) => void | Promise<void>;

export type WasmSource = WasmCallback | string | Uint8Array | FileSource;

export type WasmFsMount = string | {
  readonly path: string;
  readonly syncOnClose?: boolean;
};

export type WasmPermissions = {
  readonly network?: boolean;
  readonly fs?: boolean | Readonly<Record<string, WasmFsMount>>;
  readonly env?: Readonly<Record<string, string>>;
};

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

export type WasmOptions = {
  readonly runtime?: WasmRuntime;
  readonly permissions?: WasmPermissions;
  readonly files?: Readonly<Record<string, string | Uint8Array>>;
  readonly packages?: readonly string[];
  readonly command?: string;
  readonly args?: readonly string[];
  readonly entry?: string;
  readonly timeoutMs?: number;
  readonly startupTimeoutMs?: number;
  readonly maxFrameBytes?: number;
  readonly cache?: false | "memory" | string;
  /** Optional persistent sidecar (`true`) or warm WASM pool (`2` or `PoolConfig`). */
  readonly pool?: PoolOption;
};

export type Wasm = {
  readonly id: WasmId;
  readonly runtime: WasmRuntime;
  /** Deliver a message INTO the isolate. Sync by default; returns a promise when a `SendPolicy` is passed. */
  readonly receive: {
    (msg: string, data?: unknown): FutureResult<void>;
    (msg: string, data: unknown, options: SendPolicy): Promise<FutureResult<void>>;
  };
  /** React to isolate events (`"msg"`, `"start"`, `"busy"`, `"idle"`, `"queue"`, `"exit"`, `"error"`). */
  readonly on: <K extends WasmEventName>(event: K, fn: (payload: WasmEventMap[K]) => void) => () => void;
  /** Live utilization and queue snapshot. */
  readonly stats: () => PoolStats;
  /** Stop the isolate (or all pooled slots) and release its sandbox resources. */
  readonly stop: () => Promise<void>;
  /** Virtual sandbox filesystem — present only when `permissions.fs` is enabled. */
  readonly fs?: WasmFileSystem;
};

/** Isolation backend for unified `createIsolate(source, options?)`. */
export type IsolateType = "wasm" | "vm";

/** Options for `createIsolate(source, options?)`. Defaults to `type: "wasm"`. */
export type IsolateOptions =
  | ({ readonly type?: "wasm" } & WasmOptions)
  | ({ readonly type: "vm" } & VmOptions);

/** Unified isolate handle returned by `createIsolate(source, options?)`. */
export type Isolate = Wasm | Vm;

export type MainToWasmMessage =
  | { readonly v: 1; readonly type: "INIT"; readonly id: WasmId }
  | { readonly v: 1; readonly type: "MSG"; readonly msg: WasmMessage }
  | { readonly v: 1; readonly type: "CLOSE" };

export type WasmToMainMessage =
  | { readonly v: 1; readonly type: "READY" }
  | { readonly v: 1; readonly type: "SEND"; readonly msg: string; readonly data?: unknown }
  | { readonly v: 1; readonly type: "ERROR"; readonly error: string }
  | { readonly v: 1; readonly type: "CLOSED" };
