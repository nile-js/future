/**
 * Tier 2 write→read latency: actor writes to SAB, main thread auto-receives
 * handle via subscriber (push model), reads from SAB.
 * Varies payload size to show zero-copy scaling.
 */

import { bench, type BenchResult } from "./harness";
import { createSupervisor } from "../src/future/supervisor";
import type { Message } from "../src/future/types";

function waitForHandleMessage(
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
      if (m.msg === match && m.handle) {
        clearTimeout(timer);
        unsub();
        resolve(m);
      }
    });
  });
}

export async function tier2WriteRead(payloadSize: number): Promise<BenchResult> {
  const boxSize = Math.max(payloadSize * 2, 1024);
  const sup = createSupervisor({
    maxActors: 5,
    memory: { poolSize: 2, boxSize },
    timeouts: { defaultLeaseMs: 5000 },
  });

  const data = "x".repeat(payloadSize);
  const actor = sup.spawn(async (self, msg: unknown, ctx) => {
    const encoded = ctx.fmt.encode({ text: (msg as { input: string }).input });
    await ctx.write({ msg: "result", type: "json", data: encoded, share: "owner" });
  }, { mode: "worker" });

  const result = await bench(`tier2: write+read ${payloadSize}B`, async () => {
    const promise = waitForHandleMessage(actor, "result");
    actor.receive({ input: data });
    const msg = await promise;

    const reader = actor.read(msg);
    if (reader) {
      reader.json();
      actor.release(msg.handle!);
    }
  }, { warmup: 5, iterations: 20, rounds: 3 });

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
