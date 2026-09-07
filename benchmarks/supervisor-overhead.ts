/**
 * Baseline: raw worker postMessage round-trip (no actor system).
 * Measures the floor — what the actor system is taxed on top of.
 */

import { bench, type BenchResult } from "./harness";
import { Worker } from "node:worker_threads";

export async function rawWorkerRoundTrip(): Promise<BenchResult> {
  const worker = new Worker(`
    const { parentPort } = require("node:worker_threads");
    parentPort.on("message", (msg) => {
      if (msg.type === "echo") parentPort.postMessage({ type: "echoed", id: msg.id });
    });
  `, { eval: true });

  let nextId = 1;
  const pending = new Map<number, () => void>();

  worker.on("message", (msg: { type: string; id: number }) => {
    if (msg.type === "echoed") {
      const resolve = pending.get(msg.id);
      if (resolve) {
        pending.delete(msg.id);
        resolve();
      }
    }
  });

  const result = await bench("raw worker: postMessage round-trip", async () => {
    const id = nextId++;
    await new Promise<void>((resolve) => {
      pending.set(id, resolve);
      worker.postMessage({ type: "echo", id });
    });
  }, { warmup: 10, iterations: 100, rounds: 5 });

  worker.terminate();
  return result;
}

import { argv } from "process";
if (argv[1]?.endsWith("supervisor-overhead.ts")) {
  const r = await rawWorkerRoundTrip();
  console.log(`typical ${r.typicalMs}ms, ${r.howManyPerSec} per sec`);
}
