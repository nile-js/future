/**
 * Actor spawn latency: time from spawn() to actor ready (first signal received).
 * Terminates actor after each iteration to avoid leaking past maxActors.
 */

import { bench, type BenchResult } from "./harness";
import { createSupervisor } from "../src/future/supervisor";

export async function actorSpawnLatency(): Promise<BenchResult> {
  const sup = createSupervisor({
    maxActors: 50,
    memory: { poolSize: 2, boxSize: 64 },
    timeouts: { defaultLeaseMs: 5000 },
  });

  const result = await bench("actor: spawn + first signal", async () => {
    const actor = sup.spawn(async (self) => {
      self.emit("ready");
    }, { mode: "worker" });

    await new Promise<void>((resolve) => {
      const unsub = actor.subscribe((msg) => {
        if (msg.msg === "ready") {
          unsub();
          resolve();
        }
      });
      actor.receive("start");
    });

    actor.terminate();
  }, { warmup: 5, iterations: 20, rounds: 5 });

  await sup.shutdown();
  return result;
}

import { argv } from "process";
if (argv[1]?.endsWith("actor-spawn-latency.ts")) {
  const r = await actorSpawnLatency();
  console.log(`typical ${r.typicalMs}ms, ${r.howManyPerSec} per sec`);
}
