// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { existsSync, readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const parts = [...readFileSync("src/index.ts", "utf8").matchAll(/"\.\/components\/([^/]+)\//g)].map((match) => match[1]);

describe("stories", () => {
  it.each([...new Set(parts)].filter((part) => part !== "link"))("%s has a story", (part) => {
    // Stories are the browser tests; a part without one is never drawn before a release.
    expect(existsSync(`src/components/${part}/${part}.stories.tsx`)).toBe(true);
  });
});
