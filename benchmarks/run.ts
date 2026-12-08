/**
 * Run the benchmark suite a few times, then average the results.
 * Usage: bun run benchmarks/run.ts
 */

import { tier1Throughput } from "./tier1-throughput";
import { tier2WriteRead } from "./tier2-write-read";
import { actorSpawnLatency } from "./actor-spawn-latency";
import { poolContention } from "./memory-pool";
import { rawWorkerRoundTrip } from "./supervisor-overhead";
import { createActor } from "../src/future/create-actor";
import { averageRuns, bench, type BenchResult } from "./harness";

async function actorPoolBatch(): Promise<BenchResult> {
  const pool = createActor((self, msg) => {
    const payload = msg.data as { readonly n: number };
    self.send("done", { n: payload.n * 2 });
  }, { pool: 4 });

  const result = await bench("createActor({ pool: 4 }): 24 jobs", async () => {
    await Promise.all(
      Array.from({ length: 24 }, (_, i) => pool.receive("job", { n: i }, { timeout: 5000 })),
    );
  }, { warmup: 10, iterations: 50, rounds: 3 });

  await pool.stop();
  return result;
}

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

const RUNS = 3;

type SuiteResult = { readonly name: string; readonly result: BenchResult; readonly isBaseline: boolean };

async function runOneSuite(): Promise<SuiteResult[]> {
  const out: SuiteResult[] = [];

  const runBench = async (name: string, fn: () => Promise<BenchResult>, isBaseline = false) => {
    const r = await fn();
    out.push({ name, result: r, isBaseline });
    console.log(`    ok: ${name}`);
    await wait(300);
  };

  await runBench("raw worker echo (no actor system)", rawWorkerRoundTrip, true);
  await runBench("actor sends 100 signals", tier1Throughput);

  for (const size of [64, 256, 1024, 4096]) {
    await runBench(`shared memory write+read ${size}B`, () => tier2WriteRead(size));
  }
  await runBench("shared memory write+read 1MB raw (0-copy)", () => tier2WriteRead(1024 * 1024, true));

  await runBench("create actor + first signal", actorSpawnLatency);
  await runBench("createActor({ pool: 4 }): 24 jobs", actorPoolBatch);
  await runBench("memory pool: 6 write+read+release", poolContention);

  return out;
}

function fmtMs(n: number): string {
  return n < 1 ? `${(n * 1000).toFixed(0)}µs` : `${n.toFixed(2)}ms`;
}

function printResults(suiteLabel: string, items: SuiteResult[]) {
  console.log(`\n${suiteLabel}`);
  console.log("-".repeat(72));

  for (const item of items) {
    const r = item.result;
    console.log(`  ${item.name}${item.isBaseline ? "  [no actor system]" : ""}`);
    console.log(`    typical time:  ${fmtMs(r.typicalMs)}   (p50)`);
    console.log(`    slowest 5%:    ${fmtMs(r.slowest5Ms)}   (p95)`);
    console.log(`    slowest 1%:    ${fmtMs(r.slowest1Ms)}   (p99)`);
    console.log(`    worst:         ${fmtMs(r.worstMs)}   (the single slowest run)`);
    console.log(`    how many/sec:  ${r.howManyPerSec}`);
    console.log(`    memory:        added ${r.memoryAddedMB}MB, peak ${r.peakMemoryMB}MB total`);
    console.log();
  }
}

async function main() {
  console.log("\n@nilejs/future benchmarks");
  console.log(`Each benchmark is measured ${RUNS} times, then averaged.`);
  console.log("Close other heavy programs for accurate numbers.");

  const runs: SuiteResult[][] = [];
  for (let i = 1; i <= RUNS; i++) {
    console.log(`\n=== Run ${i}/${RUNS} ===`);
    const suite = await runOneSuite();
    runs.push(suite);
  }

  const first = runs[0]!;
  const averaged: SuiteResult[] = averageRuns(runs.map((r) => r.map((s) => s.result))).map((result) => ({
    name: result.name,
    result,
    isBaseline: first.find((s) => s.result.name === result.name)?.isBaseline ?? false,
  }));

  printResults(`AVERAGE OF ${RUNS} RUNS`, averaged);
}

main().catch((err) => {
  console.error("Benchmark failed:", err);
  process.exit(1);
});
