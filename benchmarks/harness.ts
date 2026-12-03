/**
 * Benchmark harness for @nilejs/future.
 * Runs each benchmark several rounds, tracks memory, reports in plain language.
 */

export type BenchResult = {
  readonly name: string;
  readonly iterations: number;     // how many times the action ran per round
  readonly rounds: number;         // how many rounds were averaged
  readonly typicalMs: number;      // "typical" time per action (p50)
  readonly slowest5Ms: number;     // worst 5% of actions (p95)
  readonly slowest1Ms: number;     // worst 1% of actions (p99)
  readonly worstMs: number;        // single worst action
  readonly fastestMs: number;      // single fastest action
  readonly averageMs: number;      // plain average
  readonly howManyPerSec: number;  // actions per second
  readonly memoryAddedMB: number;  // heap growth while measuring
  readonly peakMemoryMB: number;   // highest memory usage seen
};

function percentiles(sorted: number[]): {
  p50: number; p95: number; p99: number; min: number; max: number; mean: number;
} {
  const len = sorted.length;
  const idx = (p: number) => sorted[Math.min(Math.floor((len * p) / 100), len - 1)]!;
  return {
    p50: idx(50), p95: idx(95), p99: idx(99),
    min: sorted[0]!, max: sorted[len - 1]!,
    mean: sorted.reduce((a, b) => a + b, 0) / len,
  };
}

function sampleMemory(): { heapMB: number; rssMB: number } {
  if (typeof Bun !== "undefined" && Bun.gc) Bun.gc(true);
  const m = process.memoryUsage();
  return {
    heapMB: Math.round((m.heapUsed / 1024 / 1024) * 100) / 100,
    rssMB: Math.round((m.rss / 1024 / 1024) * 100) / 100,
  };
}

const round2 = (n: number) => Math.round(n * 100) / 100;

export async function bench(
  name: string,
  fn: () => Promise<void>,
  options?: { readonly warmup?: number; readonly iterations?: number; readonly rounds?: number },
): Promise<BenchResult> {
  const warmup = options?.warmup ?? 10;
  const iterations = options?.iterations ?? 100;
  const rounds = options?.rounds ?? 5;

  for (let i = 0; i < warmup; i++) await fn();

  const memBefore = sampleMemory();
  let peakRssMB = memBefore.rssMB;

  const perRound = {
    typicalMs: [] as number[],
    slowest5Ms: [] as number[],
    slowest1Ms: [] as number[],
    worstMs: [] as number[],
    fastestMs: [] as number[],
    averageMs: [] as number[],
    howManyPerSec: [] as number[],
  };

  for (let round = 0; round < rounds; round++) {
    const times: number[] = [];
    const start = performance.now();

    for (let i = 0; i < iterations; i++) {
      const t0 = performance.now();
      await fn();
      times.push(performance.now() - t0);
    }

    const totalMs = performance.now() - start;
    times.sort((a, b) => a - b);
    const p = percentiles(times);

    perRound.typicalMs.push(p.p50);
    perRound.slowest5Ms.push(p.p95);
    perRound.slowest1Ms.push(p.p99);
    perRound.worstMs.push(p.max);
    perRound.fastestMs.push(p.min);
    perRound.averageMs.push(p.mean);
    perRound.howManyPerSec.push((iterations / totalMs) * 1000);

    const m = sampleMemory();
    if (m.rssMB > peakRssMB) peakRssMB = m.rssMB;
  }

  const memAfter = sampleMemory();
  const avg = (vals: number[]) => round2(vals.reduce((a, b) => a + b, 0) / vals.length);

  return {
    name,
    iterations,
    rounds,
    typicalMs: avg(perRound.typicalMs),
    slowest5Ms: avg(perRound.slowest5Ms),
    slowest1Ms: avg(perRound.slowest1Ms),
    worstMs: Math.max(...perRound.worstMs),
    fastestMs: Math.min(...perRound.fastestMs),
    averageMs: avg(perRound.averageMs),
    howManyPerSec: Math.round(avg(perRound.howManyPerSec)),
    memoryAddedMB: round2(memAfter.heapMB - memBefore.heapMB),
    peakMemoryMB: peakRssMB,
  };
}

/** Combine results from multiple full-suite runs into one average. */
export function averageRuns(runs: BenchResult[][]): BenchResult[] {
  const byName = new Map<string, BenchResult[]>();
  for (const run of runs) {
    for (const r of run) {
      const list = byName.get(r.name) ?? [];
      list.push(r);
      byName.set(r.name, list);
    }
  }

  const avg = (vals: number[]) => round2(vals.reduce((a, b) => a + b, 0) / vals.length);

  return [...byName.entries()].map(([name, results]) => ({
    name,
    iterations: results[0]!.iterations,
    rounds: results[0]!.rounds,
    typicalMs: avg(results.map((r) => r.typicalMs)),
    slowest5Ms: avg(results.map((r) => r.slowest5Ms)),
    slowest1Ms: avg(results.map((r) => r.slowest1Ms)),
    worstMs: avg(results.map((r) => r.worstMs)),
    fastestMs: avg(results.map((r) => r.fastestMs)),
    averageMs: avg(results.map((r) => r.averageMs)),
    howManyPerSec: Math.round(avg(results.map((r) => r.howManyPerSec))),
    memoryAddedMB: avg(results.map((r) => r.memoryAddedMB)),
    peakMemoryMB: avg(results.map((r) => r.peakMemoryMB)),
  }));
}
