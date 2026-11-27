/**
 * Barrel export for @nilejs/future public API.
 */

// Types
export type {
  ActorCallback,
  ActorConfig,
  ActorContext,
  ActorDiagnostics,
  ActorGroup,
  ActorGroupConfig,
  ActorRef,
  ActorSelf,
  BoxEntry,
  ChainableReader,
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
export { createVm } from "./vm";
export { match } from "./match-msg";