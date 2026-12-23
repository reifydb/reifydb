// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, it, expect } from "vitest";

const base = readFileSync(fileURLToPath(new URL("./base.css", import.meta.url)), "utf8");
const theme = readFileSync(fileURLToPath(new URL("./theme.css", import.meta.url)), "utf8");

function rule(selector: string): string {
  const escaped = selector.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = base.match(new RegExp(`^${escaped} \\{([^}]*)\\}`, "m"));
  expect(match, `${selector} is missing from base.css`).not.toBeNull();
  return match![1];
}

function layered(selector: string): string {
  const escaped = selector.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const match = base.match(new RegExp(`^\\s+${escaped} \\{([^}]*)\\}`, "m"));
  expect(match, `${selector} is missing from the components layer`).not.toBeNull();
  return match![1];
}

describe("editorial classes in base.css", () => {
  it("defines every shared class", () => {
    // Projects style with these names; a rename here silently unstyles every project.
    for (const selector of [
      ".eyebrow",
      ".label",
      ".dialog",
      ".faq-item",
      ".faq-item__question",
      ".faq-item__answer",
      ".link-accent",
      ".link-accent:hover",
    ]) {
      rule(selector);
    }
  });

  it("rules use the rule tokens", () => {
    // Weak lines are dashed, strong lines are solid ink; that split is the whole wireframe look.
    expect(rule(".faq-item")).toContain("border-top: 1px dashed var(--color-rule)");
    expect(rule(".dialog")).toContain("border: 1px solid var(--color-rule-strong)");
  });

  it("frames are borderless boxes with the legend as a label above the content", () => {
    // Frames live in the components layer so a utility like p-0 can still override them.
    expect(layered(".frame")).not.toContain("border");
    expect(layered(".frame__legend")).toContain("display: block");
    expect(layered(".frame__legend")).toContain("color: var(--color-accent-ink)");
    expect(layered(".frame--core")).toContain("background: var(--color-core)");
    expect(base).toMatch(/^@layer components \{/m);
  });

  it("ink accents use the accent ink token", () => {
    expect(rule(".eyebrow")).toContain("color: var(--color-accent-ink)");
  });

  it("loud accents keep their roles", () => {
    // Red is the one accent on links; any other colour here would add a second loud voice.
    expect(rule(".link-accent")).toContain("text-decoration-color: var(--color-accent-red)");
    expect(rule(".link-accent:hover")).toContain("color: var(--color-accent-red)");
  });

  it("type roles use the font tokens", () => {
    expect(rule(".eyebrow")).toContain("font-family: var(--font-mono)");
    expect(rule(".label")).toContain("font-family: var(--font-mono)");
  });

  it("never repeats the token colours as raw hex", () => {
    // A raw hex copy drifts the moment the token changes.
    expect(base.toLowerCase()).not.toContain("#13294b");
    expect(base.toLowerCase()).not.toContain("#b3261e");
  });

  it("theme defines the tokens with their values", () => {
    expect(theme).toContain("--color-rule-strong: #13294b;");
    expect(theme).toContain("--color-rule-weak: #13294b33;");
    expect(theme).toContain("--color-rule: var(--color-rule-weak);");
    expect(theme).toContain("--color-accent-ink: #13294b;");
  });

  it("headings are sentence case", () => {
    // Capital headings were the shouting part of the old look; the engraving needs calm titles.
    expect(layered("h1, h2, h3")).not.toContain("text-transform");
    expect(base).not.toMatch(/h[1-6][^{]*\{[^}]*uppercase/);
  });

  it("each state has its own colour", () => {
    // Two states sharing a colour would make an update look like a delete in every demo.
    const values = ["insert", "update", "delete", "path"].map((state) => {
      const match = theme.match(new RegExp(`--color-state-${state}: ([^;]+);`));
      expect(match, `state ${state} has no token`).not.toBeNull();
      return match![1];
    });
    expect(new Set(values).size).toBe(values.length);
  });
});
