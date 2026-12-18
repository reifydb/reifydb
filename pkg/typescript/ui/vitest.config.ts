// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { defineConfig, mergeConfig } from "vitest/config";
import shared from "../vitest.shared";

export default mergeConfig(shared, defineConfig({
  test: {
    include: ["src/**/*.test.{ts,tsx}"],
    globals: true,
    environment: "jsdom",
    setupFiles: ["./vitest.setup.ts"],
    css: false,
  },
}));
