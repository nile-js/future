import { availableParallelism } from "node:os";

/** Actor caps allowed per supervisor node. */
export const MAX_ACTORS_OPTIONS = [2, 4, 8, 16, 32] as const;

export type MaxActors = (typeof MAX_ACTORS_OPTIONS)[number];

/**
 * Round the machine's usable parallelism up to the nearest allowed cap.
 * One supervisor is one cluster node; every supervisor owns this many worker
 * threads at most, excluding framework-internal actors.
 */
export function defaultMaxActors(cpuCount: number = availableParallelism()): MaxActors {
  return MAX_ACTORS_OPTIONS.find((option) => option >= cpuCount) ?? 32;
}

/** Validate an explicit cap. The cap is a worker budget. */
export function resolveMaxActors(value?: number): MaxActors {
  if (value === undefined) return defaultMaxActors();
  if (!MAX_ACTORS_OPTIONS.includes(value as MaxActors)) {
    throw new Error(
      `maxActors must be one of ${MAX_ACTORS_OPTIONS.join(", ")} (per supervisor node)`,
    );
  }
  return value as MaxActors;
}
