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
  ActorError,
  ActorErrorCode,
  ActorGroup,
  ActorGroupConfig,
  ActorId,
  ActorRef,
  ActorSelf,
  ActorSendResult,
  BoxEntry,
  Capability,
  CapabilityConstraints,
  CapabilityNamespace,
  ClusterConfig,
  ClusterGroup,
  ClusterPolicies,
  ClusterTransportConfig,
  ChainableReader,
  DataNamespace,
  DataOptions,
  DataRef,
  FanOutEntry,
  FanOutOptions,
  FanOutReport,
  DiagnosticsConfig,
  FmtType,
  FormatUtils,
  InboxEntry,
  Lock,
  MemoryConfig,
  Message,
  MatchFn,
  MatchHandlers,
  MatchReturn,
  RemoteActorAddress,
  RemoteEnvelope,
  RequestMessage,
  RequestOptions,
  ResourceConfig,
  ResourceLimitsConfig,
  StateNamespace,
  Store,
  Scheduler,
  ScheduledJob,
  ScheduledJobKind,
  ResourceMethodConfig,
  ResourcesConfig,
  RetryConfig,
  ShareConfig,
  Supervisor,
  SupervisorConfig,
  SupervisorDiagnostics,
  SupervisionStrategy,
  TaskSettled,
  TimeoutConfig,
  Vm,
  VmCallback,
  VmContext,
  VmId,
  VmMessage,
  VmSelf,
} from "./types";

// Public API
export { createSupervisor } from "./supervisor";
export { MAX_ACTORS_OPTIONS, defaultMaxActors } from "./limits";
export type { MaxActors } from "./limits";
export { describeActorError } from "./errors";
export { isRequestMessage } from "./messages";
export { createCapability } from "./capability";
export { createClusterGroup } from "./cluster";
export { createScheduler } from "./scheduler";
export { createStore } from "./store";
export { createVm } from "./vm";
export { match } from "./match-msg";