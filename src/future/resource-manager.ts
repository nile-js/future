import type { ResourcesConfig } from "./types";
import { safeTry } from "slang-ts";

/**
 * Main-thread resource registry. Validates input/output with Zod.
 * Executes handlers. Calls release hooks on cleanup.
 *
 * @param resources - Resource configuration map, or undefined for empty
 * @returns Execute and releaseAll functions
 */
export function createResourceManager(resources: ResourcesConfig | undefined): {
  readonly execute: (resource: string, method: string, args: unknown) => Promise<unknown>;
  readonly releaseAll: () => Promise<void>;
} {
  const config = resources ?? {};

  const execute = async (resource: string, method: string, args: unknown): Promise<unknown> => {
    const resourceConfig = config[resource];
    if (!resourceConfig) throw new Error(`Resource not found: ${resource}`);

    if (method === "release") throw new Error("Cannot call release as method");

    const entry = resourceConfig[method];
    if (!entry) throw new Error(`Method not found: ${resource}.${method}`);

    // Shorthand plain function handler (no schema validation)
    if (typeof entry === "function") {
      const fnResult = await safeTry(() => (entry as (input: unknown) => unknown | Promise<unknown>)(args));
      if (fnResult.isErr) throw new Error(fnResult.error);
      return fnResult.value;
    }

    let validatedInput: unknown = args;
    if (entry.input) {
      const inputResult = entry.input.safeParse(args);
      if (!inputResult.success) throw new Error(inputResult.error.message);
      validatedInput = inputResult.data;
    }

    const handlerResult = await safeTry(() => entry.handler(validatedInput));
    if (handlerResult.isErr) throw new Error(handlerResult.error);

    if (entry.output) {
      const outputResult = entry.output.safeParse(handlerResult.value);
      if (!outputResult.success) throw new Error(outputResult.error.message);
      return outputResult.data;
    }

    return handlerResult.value;
  };

  const releaseAll = async (): Promise<void> => {
    for (const [, resourceConfig] of Object.entries(config)) {
      const release = resourceConfig.release;
      if (typeof release === "function") {
        const releaseResult = await safeTry(() => release());
        if (releaseResult.isErr) {
          // Continue releasing other resources — error swallowed per design
        }
      }
    }
  };

  return { execute, releaseAll } as const;
}
