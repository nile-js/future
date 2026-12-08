import { defineConfig } from "tsdown";

export default defineConfig({
  entry: {
    index: "index.ts",
    fp: "src/fp.ts",
    "worker-bootstrap": "src/future/worker-bootstrap.ts",
    "vm-bootstrap": "src/future/vm-bootstrap.ts",
  },
  format: ["esm"],
  platform: "node",
  target: "node20",
  dts: true,
  clean: true,
  minify: true,
  outExtensions: () => ({ js: ".js", dts: ".d.ts" }),
  deps: { neverBundle: ["bun:sqlite", "node:sqlite", "@wasmer/sdk", "@wasmer/sdk/node"] },
});
