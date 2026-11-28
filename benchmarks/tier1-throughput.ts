/**
 * Tier 1 throughput: actor self.emit → subscriber receives.
 * Measures signal dispatch rate.
 */

import { bench, type BenchResult } from "./harness";
import { createSupervisor } from "../src/future/supervisor";
import type { Message } from "../src/future/types";

function waitForMessage(
  actor: ReturnType<ReturnType<typeof createSupervisor>["spawn"]>,
  match: string,
  timeoutMs: number = 5000,
): Promise<Message> {
  return new Promise<Message>((resolve, reject) => {
    const timer = setTimeout(() => {
      unsub();
      reject(new Error(`timeout waiting for "${match}"`));
    }, timeoutMs);

    const unsub = actor.subscribe((m) => {
      if (m.msg === match) {
        clearTimeout(timer);
        unsub();
        resolve(m);
      }
    });
  });
}

export async function tier1Throughput(): Promise<BenchResult> {
  const sup = createSupervisor({
    maxActors: 5,
    memory: { poolSize: 2, boxSize: 64 },
    timeouts: { defaultLeaseMs: 5000 },
  });

  const actor = sup.spawn(async (self) => {
    for (let i = 0; i < 100; i++) {
      self.emit("tick", { i });
    }
    self.emit("done");
  }, { mode: "worker" });

  const result = await bench("tier1: 100 signals dispatched", async () => {
    // Wait for all 100 ticks + 1 done = 101 messages
    let count = 0;
    const promise = new Promise<void>((resolve) => {
      const unsub = actor.subscribe((msg) => {
        if (msg.msg === "tick") count++;
        if (msg.msg === "done") {
          unsub();
          resolve();
        }
      });
    });

    actor.receive("start");
    await promise;
  }, { warmup: 5, iterations: 10, rounds: 5 });

  await sup.shutdown();
  return result;
}

import { argv } from "process";
if (argv[1]?.endsWith("tier1-throughput.ts")) {
  const r = await tier1Throughput();
  console.log(`typical ${r.typicalMs}ms, ${r.howManyPerSec} per sec`);
}
