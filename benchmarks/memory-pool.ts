/**
 * Memory pool contention: box acquisition/release under load.
 * Pool of 3 boxes, sequential writes with read+release between each.
 */

import { bench, type BenchResult } from "./harness";
import { createSupervisor } from "../src/future/supervisor";
import type { Message } from "../src/future/types";

function writeReadRelease(
  actor: ReturnType<ReturnType<typeof createSupervisor>["spawn"]>,
): Promise<void> {
  return new Promise<void>((resolve) => {
    let done = false;
    const unsub = actor.subscribe((msg) => {
      if (msg.msg === "data" && msg.handle && !done) {
        done = true;
        unsub();
        const reader = actor.read(msg);
        if (reader) reader.json();
        actor.release(msg.handle);
        resolve();
      }
    });
    actor.receive("go");
  });
}

export async function poolContention(): Promise<BenchResult> {
  const sup = createSupervisor({
    maxActors: 10,
    memory: { poolSize: 3, boxSize: 1024 },
    timeouts: { defaultLeaseMs: 5000 },
  });

  const actor = sup.spawn(async (self, _msg: unknown, ctx) => {
    const data = ctx.fmt.encode({ ok: true });
    await ctx.write({ msg: "data", type: "json", data, share: "owner" });
  }, { mode: "worker" });

  // Warm up: confirm actor is responsive
  await writeReadRelease(actor);

  const result = await bench("pool: 3 boxes, 6 sequential write+read+release", async () => {
    for (let i = 0; i < 6; i++) {
      await writeReadRelease(actor);
    }
  }, { warmup: 3, iterations: 10, rounds: 3 });

  await sup.shutdown();
  return result;
}

import { argv } from "process";
if (argv[1]?.endsWith("memory-pool.ts")) {
  const r = await poolContention();
  console.log(`typical ${r.typicalMs}ms, ${r.howManyPerSec} per sec`);
}
