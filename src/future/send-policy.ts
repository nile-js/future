import { superPromise } from "slang-ts";
import { actorErr, actorOk } from "./errors";
import type { FutureResult, SendPolicy } from "./types";

/** Returns true when any delivery or execution policy option is set. */
export function hasSendPolicy(options?: SendPolicy): boolean {
  if (!options) return false;
  return (
    options.timeout !== undefined ||
    options.retry !== undefined ||
    options.delay !== undefined ||
    options.defer !== undefined
  );
}

/** Validate numeric policy options before scheduling any work. */
function validateSendPolicy(policy: SendPolicy): FutureResult<void> | null {
  if (policy.timeout !== undefined && (!Number.isFinite(policy.timeout) || policy.timeout <= 0)) {
    return actorErr("INVALID_INPUT", "send() timeout must be a positive finite number of milliseconds");
  }
  if (policy.retry !== undefined && (!Number.isInteger(policy.retry) || policy.retry < 0)) {
    return actorErr("INVALID_INPUT", "send() retry must be a non-negative integer");
  }
  if (policy.delay !== undefined && (!Number.isFinite(policy.delay) || policy.delay < 0)) {
    return actorErr("INVALID_INPUT", "send() delay must be a non-negative finite number of milliseconds");
  }
  return null;
}

/**
 * Execute a send attempt under `slang-ts`'s `superPromise` policies
 * (`timeout`, `retry`, `delay`, `defer`). Always resolves to `FutureResult<void>`.
 */
export async function executeWithSendPolicy(params: {
  readonly policy: SendPolicy;
  readonly attempt: (signal: AbortSignal) => FutureResult<void> | Promise<FutureResult<void>>;
  readonly onTimeout?: () => void;
  readonly timeoutMessage: string;
}): Promise<FutureResult<void>> {
  const { policy, attempt, onTimeout, timeoutMessage } = params;
  const invalid = validateSendPolicy(policy);
  if (invalid) return invalid;

  let timedOut = false;
  let lastFailure: FutureResult<void> | null = null;

  const settled = await superPromise<void>(
    async (signal) => {
      const onAbort = () => {
        if (policy.timeout !== undefined) {
          timedOut = true;
          onTimeout?.();
        }
      };
      signal.addEventListener("abort", onAbort, { once: true });
      try {
        const result = await attempt(signal);
        if (result.isErr) {
          lastFailure = result;
        }
        return result;
      } finally {
        signal.removeEventListener("abort", onAbort);
      }
    },
    {
      timeout: policy.timeout,
      retry: policy.retry,
      delay: policy.delay,
      defer: policy.defer,
    },
  );

  if (settled.isOk) {
    return actorOk();
  }
  if (timedOut) {
    return actorErr("SEND_TIMEOUT", timeoutMessage);
  }
  if (lastFailure) {
    return lastFailure;
  }
  return actorErr("DELIVERY_FAILED", settled.error);
}
