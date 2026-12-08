/**
 * Standalone actor factory (`createActor`).
 *
 * Spawns an isolated actor (or persistent queued sidecar / warm pool via `{ pool }`)
 * without manually wiring a supervisor. Use `createSupervisor()` when coordinating
 * multiple actors with restart teams, shared services, or durable state.
 * @module create-actor
 */

import { MAX_ACTORS_OPTIONS } from "./limits";
import type { MaxActors } from "./limits";
import { resolvePoolConfig } from "./pool-runner";
import { createSupervisor } from "./supervisor";
import type { ActorRef, ActorSource, CreateActorOptions } from "./types";

function selectStandaloneCap(poolSize: number): MaxActors {
  for (const cap of MAX_ACTORS_OPTIONS) {
    if (cap >= poolSize) return cap;
  }
  throw new Error(`Standalone createActor pool size ${poolSize} exceeds maximum supervisor capacity (32)`);
}

/**
 * Create a standalone isolated actor without needing a supervisor.
 *
 * Accepts a callback function, stringified handler source, or `{ file }`.
 * Pass `{ pool: true | number | PoolConfig }` for a persistent sidecar or warm pool.
 * Calling `actor.stop()` cleans up the underlying internal supervisor automatically.
 *
 * @example
 * const mailer = createActor((self, msg) => {
 *   if (msg.msg === "emails.alert") self.send("emails.sent", msg.data);
 * });
 * mailer.on("msg", (m) => println(m.msg, m.data));
 * mailer.receive("emails.alert", { to: "oncall@acme.dev" });
 * mailer.stop();
 */
export function createActor(source: ActorSource, options?: CreateActorOptions): ActorRef {
  const poolSize = options?.pool ? resolvePoolConfig(options.pool).size : 1;
  const maxActors = selectStandaloneCap(poolSize);

  const supervisor = createSupervisor({
    maxActors,
    node: options?.node,
    cluster: options?.cluster,
    store: options?.store,
    resources: options?.resources,
    capabilities: options?.capabilities ? { enforce: true } : undefined,
    memory: options?.memory ?? { poolSize: 2, boxSize: "64kb" },
  });

  const actor = supervisor.spawn(source, {
    name: options?.name,
    timeoutMs: options?.timeoutMs,
    pool: options?.pool,
    cluster: options?.cluster,
    capabilities: options?.capabilities,
  });

  let closePromise: Promise<void> | null = null;
  const stop = (): Promise<void> => {
    if (!closePromise) {
      closePromise = (async () => {
        await actor.stop();
        await supervisor.shutdown();
      })();
    }
    return closePromise;
  };

  return Object.freeze({
    id: actor.id,
    address: actor.address,
    receive: actor.receive,
    on: actor.on,
    stats: actor.stats,
    stop,
    read: actor.read,
    release: actor.release,
    use: actor.use,
    getDiagnostics: actor.getDiagnostics,
    link: actor.link,
    monitor: actor.monitor,
  });
}
