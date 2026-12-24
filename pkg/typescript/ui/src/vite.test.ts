// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, it, expect } from "vitest";
import { THEME_SCRIPT } from "./theme/index.js";
import { themeHead } from "./vite.js";

interface Tag {
  tag: string;
  attrs?: Record<string, string>;
  children?: string;
  injectTo?: string;
}

const theme = readFileSync(fileURLToPath(new URL("./styles/theme.css", import.meta.url)), "utf8");

function tags(): Tag[] {
  const hook = themeHead().transformIndexHtml as unknown;
  const run = typeof hook === "function" ? hook : (hook as { handler: () => unknown }).handler;
  return run() as Tag[];
}

describe("themeHead", () => {
  it("puts the theme script first in the head", () => {
    // Anywhere later the browser may paint before the script runs, and night users see a flash.
    const script = tags().find((t) => t.tag === "script");
    expect(script?.children).toBe(THEME_SCRIPT);
    expect(THEME_SCRIPT).not.toBe("");
    expect(script?.injectTo).toBe("head-prepend");
    expect(script?.attrs ?? {}).not.toHaveProperty("defer");
    expect(script?.attrs?.type).not.toBe("module");
  });

  it("tells the browser that both themes exist", () => {
    // Without this tag the page background is white until the css arrives.
    expect(tags().find((t) => t.attrs?.name === "color-scheme")?.attrs?.content).toBe("light dark");
  });

  it("the browser bar has the page colour of each theme", () => {
    // A copied colour drifts from the palette, so it is compared with the theme file.
    const [, day, night] = theme.match(/--color-bg-primary: light-dark\((#\w+), (#\w+)\)/)!;
    const bars = tags().filter((t) => t.attrs?.name === "theme-color").map((t) => [t.attrs!.media, t.attrs!.content]);
    expect(Object.fromEntries(bars)).toEqual({ "(prefers-color-scheme: light)": day, "(prefers-color-scheme: dark)": night });
  });
});
