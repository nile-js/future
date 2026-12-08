/**
 * End-to-end Node.js runtime compatibility test suite for `@nilejs/future`.
 *
 * Imports the built ESM bundle (`./dist/index.js` and `./dist/fp.js`) and exercises
 * every core subsystem under Node.js 22.5+ / 24+:
 *   1. `createActor` standalone + stringified source + `{ file }` + `pool` (sidecar, backpressure, hung-slot auto-replace, stats/events)
 *   2. `createIsolate` (`type: "vm"`) single + `pool` + hung-slot auto-replace
 *   3. `createSupervisor` + worker actors + `SendPolicy` + Tier 2 SharedArrayBuffer (`write`/`use`)
 *   4. `createStore` on built-in `node:sqlite` (`DatabaseSync`) + `resources` + `capabilities` + `release()`
 *   5. `createCluster` over both `"http"` (`node:http`) and `"socket"` (Socket.IO) transports, including remote routing into a named pooled actor
 *   6. `createScheduler` + `@nilejs/future/fp`
 *
 * Exits with code 0 cleanly (verifying zero leaked workers, timers, or sockets).
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import {
  createActor,
  createCapability,
  createCluster,
  createIsolate,
  createScheduler,
  createStore,
  createSupervisor,
  match,
} from "../dist/index.js";
import { Ok, pipe } from "../dist/fp.js";

const SECRET = "node-compat-cluster-secret-0123456789";

async function run(name, fn) {
  const t0 = Date.now();
  await fn();
  console.log(`  ok  ${name} (${Date.now() - t0}ms)`);
}

console.log(`Node.js compatibility suite (${process.version})`);

await run("1. createActor standalone + string + file + pool (sidecar, backpressure, hung replacement)", async () => {
  const dir = mkdtempSync(join(tmpdir(), "future-node-actor-"));
  const file = join(dir, "echo.mjs");
  writeFileSync(
    file,
    `export default function (self, msg) {
      if (msg.msg === "upper") self.send("reply", { text: String(msg.data.text).toUpperCase() });
    }`,
  );

  const simple = createActor((self, msg) => {
    if (msg.msg === "double") self.send("doubled", { value: msg.data.n * 2 });
  });
  const strActor = createActor(`(self, msg) => {
    if (msg.msg === "inc") self.send("inced", { value: msg.data.n + 1 });
  }`);
  const fileActor = createActor({ file });
  const sidecar = createActor(
    async (self, msg) => {
      if (msg.msg === "hang") {
        await new Promise(() => {});
        return;
      }
      await new Promise((r) => setTimeout(r, 25));
      self.send("done", { id: msg.data.id });
    },
    { pool: { size: 1, maxQueue: 1, timeout: 200 } },
  );

  const doneIds = [];
  let sawBusy = false;
  let sawIdle = false;
  sidecar.on("busy", () => { sawBusy = true; });
  sidecar.on("idle", () => { sawIdle = true; });
  sidecar.on("msg", (m) => { if (m.msg === "done") doneIds.push(m.data.id); });

  try {
    const simpleReply = await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("simple actor timeout")), 5000);
      simple.on("msg", (m) => { if (m.msg === "doubled") { clearTimeout(t); resolve(m); } });
      assert.equal(simple.receive("double", { n: 21 }).isOk, true);
    });
    assert.equal(simpleReply.data.value, 42);

    const strReply = await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("string actor timeout")), 5000);
      strActor.on("msg", (m) => { if (m.msg === "inced") { clearTimeout(t); resolve(m); } });
      assert.equal(strActor.receive("inc", { n: 9 }).isOk, true);
    });
    assert.equal(strReply.data.value, 10);

    const fileReply = await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("file actor timeout")), 5000);
      fileActor.on("msg", (m) => { if (m.msg === "reply") { clearTimeout(t); resolve(m); } });
      assert.equal(fileActor.receive("upper", { text: "node" }).isOk, true);
    });
    assert.equal(fileReply.data.text, "NODE");

    const p1 = sidecar.receive("work", { id: 1 }, { timeout: 5000 });
    const p2 = sidecar.receive("work", { id: 2 }, { timeout: 5000 });
    const overflow = sidecar.receive("work", { id: 3 });
    assert.equal(overflow.isErr, true);
    assert.equal(overflow.category, "POOL_EXHAUSTED");

    assert.equal((await p1).isOk, true);
    assert.equal((await p2).isOk, true);
    assert.deepEqual(doneIds, [1, 2]);
    assert.equal(sawBusy, true);
    assert.equal(sawIdle, true);

    const hung = await sidecar.receive("hang", {}, { timeout: 150 });
    assert.equal(hung.isErr, true);
    assert.equal(hung.category, "SEND_TIMEOUT");
    assert.ok(sidecar.stats().replaced >= 1);

    const recovered = await sidecar.receive("work", { id: 99 }, { timeout: 5000 });
    assert.equal(recovered.isOk, true);
    assert.ok(doneIds.includes(99));
  } finally {
    await simple.stop();
    await strActor.stop();
    await fileActor.stop();
    await sidecar.stop();
    rmSync(dir, { recursive: true, force: true });
  }
});

await run("2. createIsolate (type: 'vm') single + pool + hung replacement", async () => {
  const iso = createIsolate(
    async (self, msg) => {
      if (msg.msg === "hang") {
        await new Promise(() => {});
        return;
      }
      await new Promise((r) => setTimeout(r, 20));
      self.send("squared", { value: msg.data.n * msg.data.n });
    },
    { type: "vm", pool: { size: 2, timeout: 250 } },
  );

  const values = [];
  iso.on("msg", (m) => { if (m.msg === "squared") values.push(m.data.value); });

  try {
    const res = await Promise.all([
      iso.receive("calc", { n: 3 }, { timeout: 5000 }),
      iso.receive("calc", { n: 4 }, { timeout: 5000 }),
      iso.receive("calc", { n: 5 }, { timeout: 5000 }),
    ]);
    for (const r of res) assert.equal(r.isOk, true);
    assert.deepEqual(values.sort((a, b) => a - b), [9, 16, 25]);
    assert.equal(iso.stats().completed, 3);

    const hung = await iso.receive("hang", {}, { timeout: 180 });
    assert.equal(hung.isErr, true);
    assert.equal(hung.category, "SEND_TIMEOUT");
    assert.ok(iso.stats().replaced >= 1);

    const after = await iso.receive("calc", { n: 6 }, { timeout: 5000 });
    assert.equal(after.isOk, true);
    assert.ok(values.includes(36));
  } finally {
    await iso.stop();
  }
});

await run("3. createSupervisor + Tier 2 SharedArrayBuffer + store (node:sqlite) + resources/capabilities", async () => {
  const dir = mkdtempSync(join(tmpdir(), "future-node-store-"));
  const storePath = join(dir, "state.db");
  const store = createStore(storePath);
  const kvData = new Map();
  let released = false;

  const sup = createSupervisor({
    node: "node-main",
    store,
    memory: { poolSize: 4, boxSize: "64kb" },
    capabilities: { enforce: true },
    resources: {
      kv: {
        set: {
          input: z.object({ key: z.string(), value: z.string() }),
          output: z.string(),
          handler: ({ key, value }) => {
            kvData.set(key, value);
            return "ok";
          },
        },
        get: ({ key }) => kvData.get(key) ?? null,
        release: () => {
          released = true;
        },
      },
    },
  });

  try {
    const kvCap = createCapability({ resource: "kv", methods: ["get", "set"] });
    const grp = sup.createGroup({ strategy: "one-for-one" });
    const worker = grp.spawn(
      async (self, msg, ctx) => {
        if (msg.msg === "store") {
          await ctx.state.set("greeting", "hello-node");
          const got = await ctx.state.get("greeting");
          await ctx.resources.kv.set({ key: "k1", value: "v1" });
          const rv = await ctx.resources.kv.get({ key: "k1" });
          self.send("stored", { v: got.isOk ? got.value : null, rv });
        } else if (msg.msg === "sab") {
          await ctx.write("sab-ok", { items: [1, 2, 3, 4] }, { share: "owner" });
        }
      },
      { name: "worker", capabilities: [kvCap] },
    );

    const storeReply = await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("store reply timeout")), 5000);
      worker.on("error", (ev) => { clearTimeout(t); reject(new Error(ev.error)); });
      worker.on("msg", (m) => { if (m.msg === "stored") { clearTimeout(t); resolve(m); } });
      assert.equal(worker.receive("store").isOk, true);
    });
    assert.deepEqual(storeReply.data, { v: "hello-node", rv: "v1" });

    const sabReply = await new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("sab reply timeout")), 5000);
      worker.on("msg", (m) => { if (m.msg === "sab-ok" && m.handle) { clearTimeout(t); resolve(m); } });
      assert.equal(worker.receive("sab").isOk, true);
    });
    const decoded = sup.use(sabReply, (reader) => reader.json());
    assert.equal(decoded.isOk, true);
    assert.deepEqual(decoded.value, { items: [1, 2, 3, 4] });
  } finally {
    await sup.shutdown();
    store.close();
    rmSync(dir, { recursive: true, force: true });
  }
  assert.equal(released, true, "resource release() should run on supervisor shutdown");
});

await run("4. createCluster over HTTP and Socket.IO + remote routing into named pooled actor", async () => {
  for (const transportType of ["http", "socket"]) {
    const scheme = transportType === "http" ? "http" : "ws";
    const cB = createCluster({
      name: `net-${transportType}`,
      transport: transportType,
      listen: { port: 0 },
      secret: SECRET,
    });
    const portB = (await cB.ready()).port;

    const cA = createCluster({
      name: `net-${transportType}`,
      transport: transportType,
      listen: { port: 0 },
      peers: { b: `${scheme}://127.0.0.1:${portB}` },
      secret: SECRET,
    });
    await cA.ready();

    const supA = createSupervisor({ node: "a", cluster: cA });
    const supB = createSupervisor({ node: "b", cluster: cB });
    const received = [];
    let resolveAll;
    const allReceived = new Promise((resolve, reject) => {
      const t = setTimeout(() => reject(new Error("remote pooled actor message timeout")), 5000);
      resolveAll = () => { clearTimeout(t); resolve(); };
    });

    const mailer = supB.spawn(
      (self, msg) => {
        self.send("sent", { n: msg.data.n });
      },
      { name: "mailer", pool: 2 },
    );
    mailer.on("msg", (m) => {
      if (m.msg === "sent") {
        received.push(m.data.n);
        if (received.length === 2) resolveAll();
      }
    });

    try {
      const localRes = await supB.send(mailer, "deliver", { n: 1 }, { timeout: 5000 });
      assert.equal(localRes.isOk, true);

      const remoteRes = await supA.send(
        { node: "b", actor: "mailer" },
        "deliver",
        { n: 2 },
        { timeout: 5000 },
      );
      assert.equal(remoteRes.isOk, true);
      await allReceived;
      assert.deepEqual(received.sort((a, b) => a - b), [1, 2]);
    } finally {
      await supA.shutdown();
      await supB.shutdown();
      await cA.close();
      await cB.close();
    }
  }
});

await run("5. createScheduler + match + @nilejs/future/fp", async () => {
  const sched = createScheduler();
  let ticks = 0;
  try {
    const task = sched.every("25ms", () => { ticks++; });
    await new Promise((r) => setTimeout(r, 90));
    task.cancel();
    assert.ok(ticks >= 2, `expected >= 2 ticks, got ${ticks}`);

    const matched = match({ msg: "ping", data: 7 }, { ping: (m) => m.data * 3, _: () => 0 });
    assert.equal(matched, 21);

    const piped = await pipe(
      10,
      (res) => (res.isOk ? Ok(res.value + 5) : res),
      (res) => (res.isOk ? Ok(res.value * 2) : res),
    ).run();
    assert.equal(piped.isOk, true);
    assert.equal(piped.value, 30);
  } finally {
    sched.stop();
  }
});

console.log("All Node.js compatibility checks passed!");
