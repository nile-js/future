import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createSupervisor } from "../../src/future/supervisor";
import { createVm } from "../../src/future/vm";
import type { Message, VmMessage } from "../../src/future/types";

describe("file source QoL ({ file })", () => {
  it("createVm loads and runs a default-exported handler from a file", async () => {
    const dir = mkdtempSync(join(tmpdir(), "future-vm-file-"));
    const file = join(dir, "handler.ts");
    writeFileSync(
      file,
      `export default async function (self: any, msg: any, ctx: any) {
        ctx.match(msg, {
          square: (m: any) => self.emit("squared", { value: m.data.n * m.data.n }),
          _: (m: any) => self.emit("unknown", { tag: m?.msg }),
        });
      }`,
    );

    const vm = createVm({ file });
    try {
      const reply = await new Promise<VmMessage>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("vm file reply timeout")), 5000);
        vm.receive((m) => {
          if (m.msg === "squared") {
            clearTimeout(timer);
            resolve(m);
          }
        });
        vm.send({ msg: "square", data: { n: 7 } });
      });

      expect(reply.msg).toBe("squared");
      expect((reply.data as { value: number }).value).toBe(49);
    } finally {
      await vm.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("createVm throws synchronously when source file does not exist", () => {
    expect(() => createVm({ file: "/nonexistent/path/vm-handler.ts" })).toThrow("VM source file not found");
  });

  it("supervisor.spawn runs a file-based actor with request/reply and supervision", async () => {
    const dir = mkdtempSync(join(tmpdir(), "future-actor-file-"));
    const file = join(dir, "actor.ts");
    writeFileSync(
      file,
      `export default function (self: any, msg: any, ctx: any) {
        ctx.match(msg, {
          triple: (m: any) => ctx.reply(m, { value: m.data.n * 3 }),
          ping: () => self.emit("pong", { fromFile: true }),
          _: (m: any) => self.emit("error", { reason: String(m?.msg) }),
        });
      }`,
    );

    const supervisor = createSupervisor();
    try {
      const actor = supervisor.spawn({ file }, { name: "tripler" });

      const res = await supervisor.request(actor, "triple", { n: 9 }, { timeoutMs: 5000 });
      expect(res.isOk).toBe(true);
      if (res.isOk) {
        expect((res.value.data as { value: number }).value).toBe(27);
      }

      const group = supervisor.createGroup({ strategy: "one-for-one" });
      const grouped = group.spawn({ file }, { name: "grouped-file" });
      const pong = await new Promise<Message>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("grouped actor pong timeout")), 5000);
        grouped.subscribe((m) => {
          if (m.msg === "pong") {
            clearTimeout(timer);
            resolve(m);
          }
        });
        grouped.receive({ msg: "ping" });
      });
      expect((pong.data as { fromFile: boolean }).fromFile).toBe(true);
    } finally {
      await supervisor.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supervisor.spawn throws synchronously when source file does not exist", async () => {
    const supervisor = createSupervisor();
    try {
      expect(() => supervisor.spawn({ file: "/nonexistent/path/actor.ts" })).toThrow("Actor source file not found");
    } finally {
      await supervisor.shutdown();
    }
  });
});
