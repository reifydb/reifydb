// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { defineConfig } from "tsup";

export default defineConfig([
  {
    entry: ["src/index.ts", "src/vite.ts"],
    format: ["esm", "cjs"],
    dts: true,
    sourcemap: true,
    clean: true,
    external: ["react", "react-dom", "prismjs", "vite"],
    outExtension({ format }) {
      return {
        js: format === "esm" ? ".mjs" : ".cjs",
      };
    },
  },
  {
    entry: ["src/icons-cli.ts"],
    format: ["esm"],
    platform: "node",
    external: ["@napi-rs/canvas"],
    outExtension: () => ({ js: ".mjs" }),
  },
]);
