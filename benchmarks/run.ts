/**
 * Run the benchmark suite a few times, then average the results.
 * Usage: bun run benchmarks/run.ts
 */

import { tier1Throughput } from "./tier1-throughput";
import { tier2WriteRead } from "./tier2-write-read";
import { actorSpawnLatency } from "./actor-spawn-latency";
import { poolContention } from "./memory-pool";
import { rawWorkerRoundTrip } from "./supervisor-overhead";
import { averageRuns, type BenchResult } from "./harness";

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

  await runBench("create actor + first signal", actorSpawnLatency);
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
    console.log(`    typical time:  ${fmtMs(r.typicalMs)}   (half of the runs finished this fast or faster)`);
    console.log(`    slowest 5%:    ${fmtMs(r.slowest5Ms)}   (the slowest 5% of runs took this long)`);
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
