/**
 * Barrel export for @nilejs/future public API.
 */

// Types
export type {
  ActorAddress,
  ActorCallback,
  ActorConfig,
  ActorContext,
  ActorDiagnostics,
  ActorGroup,
  ActorGroupConfig,
  ActorId,
  ActorRef,
  ActorSelf,
  ActorSource,
  BoxEntry,
  Capability,
  CapabilityConstraints,
  CapabilityNamespace,
  ChainableReader,
  Cluster,
  ClusterConfig,
  ClusterPolicies,
  ClusterTransportConfig,
  DataNamespace,
  DataOptions,
  DataRef,
  DiagnosticsConfig,
  FanOutEntry,
  FanOutOptions,
  FanOutReport,
  FileSource,
  FmtType,
  FormatUtils,
  FutureError,
  FutureErrorCategory,
  FutureResult,
  InboxEntry,
  Lock,
  MatchFn,
  MatchHandlers,
  MatchReturn,
  MemoryConfig,
  Message,
  RemoteActorAddress,
  RemoteEnvelope,
  ResourceConfig,
  ResourceLimitsConfig,
  ResourceMethodConfig,
  ResourcesConfig,
  RetryConfig,
  ScheduledJob,
  ScheduledJobKind,
  Scheduler,
  SendOptions,
  ShareConfig,
  StateNamespace,
  Store,
  SupervisionStrategy,
  Supervisor,
  SupervisorConfig,
  SupervisorDiagnostics,
  TaskSettled,
  TimeoutConfig,
  Vm,
  VmCallback,
  VmContext,
  VmId,
  VmMessage,
  VmSelf,
  VmSource,
  Wasm,
  WasmCallback,
  WasmContext,
  WasmFileSystem,
  WasmFsMount,
  WasmId,
  WasmMessage,
  WasmOptions,
  WasmPermissions,
  WasmRuntime,
  WasmSelf,
  WasmSource,
  WriteOptions,
} from "./types";

// Public API
export { createSupervisor } from "./supervisor";
export { MAX_ACTORS_OPTIONS, defaultMaxActors } from "./limits";
export type { MaxActors } from "./limits";
export { createCapability } from "./capability";
export { createCluster } from "./cluster";
export { createScheduler } from "./scheduler";
export { createStore } from "./store";
export { createVm } from "./vm";
export { createWasm } from "./wasm";
export { match } from "./match-msg";
