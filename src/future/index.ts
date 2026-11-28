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
  ClusterConfig,
  ClusterGroup,
  ClusterPolicies,
  ClusterTransportConfig,
  ChainableReader,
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
  RequestOptions,
  ResourceConfig,
  ResourceLimitsConfig,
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
export { createClusterGroup } from "./cluster";
export { createVm } from "./vm";
export { match } from "./match-msg";