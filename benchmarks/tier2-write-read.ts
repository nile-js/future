/**
 * Tier 2 write→read latency: actor writes to SAB, main thread auto-receives
 * handle via subscriber (push model), reads from SAB.
 * Varies payload size to show zero-copy scaling.
 */

import { bench, type BenchResult } from "./harness";
import { createSupervisor } from "../src/future/supervisor";
import type { Message } from "../src/future/types";

export async function tier2WriteRead(payloadSize: number, rawBinary = false): Promise<BenchResult> {
  const boxSize = Math.max(payloadSize * 2, 1024);
  const sup = createSupervisor({
    maxActors: 32,
    memory: { poolSize: 2, boxSize },
    timeouts: { defaultLeaseMs: 5000 },
  });

  const actor = sup.spawn(async (self, msg, ctx) => {
    const req = msg.data as { readonly size: number; readonly raw: boolean };
    const holder = self as unknown as { _json?: { text: string }; _bin?: Uint8Array };
    if (req.raw) {
      if (!holder._bin || holder._bin.byteLength !== req.size) {
        holder._bin = new Uint8Array(req.size);
        holder._bin[0] = 42;
      }
      await ctx.write("result", holder._bin, { type: "binary" });
    } else {
      if (!holder._json || holder._json.text.length !== req.size) {
        holder._json = { text: "x".repeat(req.size) };
      }
      await ctx.write("result", holder._json);
    }
  });

  // Persistent listener avoids per-iteration setTimeout + subscribe/unsubscribe noise
  let resolveNext: ((msg: Message) => void) | null = null;
  const unsub = actor.on("msg", (m) => {
    if (m.msg === "result" && m.handle && resolveNext) {
      const done = resolveNext;
      resolveNext = null;
      done(m);
    }
  });

  const label = rawBinary
    ? `tier2: write+read ${payloadSize >= 1024 * 1024 ? `${payloadSize / (1024 * 1024)}MB` : `${payloadSize}B`} raw (0-copy)`
    : `tier2: write+read ${payloadSize}B`;

  const result = await bench(label, async () => {
    const msg = await new Promise<Message>((resolve) => {
      resolveNext = resolve;
      actor.receive("work", { size: payloadSize, raw: rawBinary });
    });
    if (rawBinary) {
      actor.use(msg, (reader) => reader.raw()[0]);
    } else {
      actor.use(msg, (reader) => reader.json());
    }
  }, { warmup: 30, iterations: 100, rounds: 3 });

  unsub();
  await sup.shutdown();
  return result;
}

import { argv } from "process";
if (argv[1]?.endsWith("tier2-write-read.ts")) {
  for (const size of [64, 256, 1024, 4096]) {
    const r = await tier2WriteRead(size);
    console.log(`${size}B: typical ${r.typicalMs}ms, ${r.howManyPerSec} per sec`);
  }
}
