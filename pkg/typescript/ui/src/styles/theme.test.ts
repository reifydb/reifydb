// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
// @vitest-environment node

import { readFileSync, readdirSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, it, expect } from "vitest";

const src = fileURLToPath(new URL("..", import.meta.url));
const theme = readFileSync(`${src}/styles/theme.css`, "utf8");
const base = readFileSync(`${src}/styles/base.css`, "utf8");
const prism = readFileSync(`${src}/styles/prism-theme.css`, "utf8");
const colors = new Map(
  [...theme.matchAll(/--color-([\w-]+): light-dark\((#[0-9a-f]{6}), (#[0-9a-f]{6})\);/g)].map((m) => [m[1], { day: m[2], night: m[3] }]),
);
const THEMES = ["day", "night"] as const;

function channels(hex: string): number[] {
  return [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).map((c) => (c <= 0.04045 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
}

function contrast(a: string, b: string): number {
  const [hi, lo] = [a, b].map((hex) => channels(hex).reduce((sum, c, i) => sum + c * [0.2126, 0.7152, 0.0722][i], 0)).sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
}

function oklab(hex: string): number[] {
  const [r, g, b] = channels(hex);
  const l = Math.cbrt(0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b);
  const m = Math.cbrt(0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b);
  const s = Math.cbrt(0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b);
  return [0.2104542553 * l + 0.793617785 * m - 0.0040720468 * s, 1.9779984951 * l - 2.428592205 * m + 0.4505937099 * s, 0.0259040371 * l + 0.7827717662 * m - 0.808675766 * s];
}

function distance(a: string, b: string): number {
  return Math.hypot(...oklab(a).map((v, i) => v - oklab(b)[i]));
}

function sources(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? sources(`${dir}/${e.name}`) : [`${dir}/${e.name}`]));
}

const SURFACES = ["bg-primary", "bg-secondary", "bg-tertiary", "bg-elevated"];
const READABLE: [string, string[]][] = [
  ["text-primary", [...SURFACES, "state-change", "state-delete"]],
  ["text-secondary", SURFACES],
  ["text-muted", SURFACES],
  ["live", ["bg-primary", "bg-secondary"]],
  ["status-success", ["bg-primary", "bg-secondary"]],
  ["status-warning", ["bg-primary", "bg-secondary"]],
  ["status-error", ["bg-primary", "bg-secondary"]],
  ["on-action", ["action"]],
  ["on-mark", ["mark"]],
];

const SYNTAX_HUES = ["syntax-keyword", "syntax-function", "syntax-type", "syntax-string", "syntax-number", "syntax-variable"];
const SYNTAX_INKS = [...SYNTAX_HUES, "syntax-text", "syntax-punctuation", "syntax-comment"];

describe("theme colours", () => {
  it("every colour has a day and a night value", () => {
    // A single value would look right in one theme and be unreadable in the other.
    const names = [...theme.matchAll(/--color-([\w-]+):/g)].map((m) => m[1]);
    expect(names.length).toBeGreaterThan(0);
    expect(names.filter((name) => !colors.has(name))).toEqual([]);
  });

  it.each(THEMES.flatMap((t) => READABLE.flatMap(([text, on]) => on.map((bg) => [t, text, bg] as const))))("%s: %s is readable on %s", (t, text, bg) => {
    // Below 4.5 the text fails for readers with weaker sight, so no palette change may go under it.
    expect(contrast(colors.get(text)![t], colors.get(bg)![t])).toBeGreaterThanOrEqual(4.5);
  });

  it.each(THEMES)("%s: up, down, warning and live cannot be mistaken for each other", (t) => {
    // Amber means just changed; a warning or a price in nearly the same colour would lie about that.
    const names = ["status-success", "status-error", "status-warning", "live"];
    for (const [i, a] of names.entries()) {
      for (const b of names.slice(i + 1)) {
        expect(distance(colors.get(a)![t], colors.get(b)![t]), `${a} and ${b}`).toBeGreaterThan(0.05);
      }
    }
  });

  it.each(THEMES)("%s: code is readable on its box, on the current line and when selected", (t) => {
    // Pale code on its own box is what made the first palette unreadable; selected text may go slightly lower.
    for (const ink of SYNTAX_INKS) {
      expect(contrast(colors.get(ink)![t], colors.get("syntax-bg")![t]), ink).toBeGreaterThanOrEqual(5);
      expect(contrast(colors.get(ink)![t], colors.get("syntax-line")![t]), ink).toBeGreaterThanOrEqual(4.5);
      expect(contrast(colors.get(ink)![t], colors.get("syntax-selection")![t]), ink).toBeGreaterThanOrEqual(4);
    }
  });

  it.each(THEMES)("%s: no two code colours look alike, and none looks like up, down, warning or live", (t) => {
    // Amber, green and red must keep one meaning, otherwise a word in the code reads as a status.
    const kept = ["status-success", "status-error", "status-warning", "live", "mark"];
    for (const [i, a] of SYNTAX_HUES.entries()) {
      for (const b of SYNTAX_HUES.slice(i + 1)) expect(distance(colors.get(a)![t], colors.get(b)![t]), `${a} and ${b}`).toBeGreaterThan(0.09);
      for (const b of kept) expect(distance(colors.get(a)![t], colors.get(b)![t]), `${a} and ${b}`).toBeGreaterThan(0.08);
    }
  });

  it("read-only code uses the same colours as the editor", () => {
    // A second colour list drifts, so the same word would look different in the docs and in the editor.
    const color = (token: string) => [...prism.matchAll(/([^{}]+)\{([^}]*)\}/g)].filter(([, names]) => names.split(",").some((n) => n.trim() === `.token.${token}`)).map(([, , body]) => body.match(/color: var\(--color-([\w-]+)\)/)?.[1]);
    const expected = { keyword: "syntax-keyword", function: "syntax-function", "class-name": "syntax-type", string: "syntax-string", number: "syntax-number", boolean: "syntax-number", variable: "syntax-variable", punctuation: "syntax-punctuation", operator: "syntax-punctuation", comment: "syntax-comment" };
    for (const [token, name] of Object.entries(expected)) expect(color(token), token).toEqual([name]);
    expect(prism).toMatch(/pre\[class\*="language-"\] \{[^}]*color: var\(--color-syntax-text\);/);
  });

  it("components and styles only use colours that exist", () => {
    // A deleted name leaves the class without a rule, so the element silently loses its colour.
    const unknown = new Set<string>();
    const old = /(?:--color-|(?<![\w-])(?:bg|text|border(?:-[trblxy])?|ring|decoration|fill|stroke|outline|accent|divide)-)((?:primary|primary-light|primary-dark|accent-(?:red|ink)|core|forest(?:-border)?|border-(?:light|subtle|ghost)|rule(?:-strong|-weak)?|bg-tint|code-[a-z-]+|input-bg(?:-focus)?|gray-\d+|status-info|state-(?:insert|update|path)))(?![\w-])/g;
    const named = /(?<![\w-])(?:bg|text|border(?:-[trblxy])?|ring|decoration|fill|stroke|outline|accent|divide)-((?:bg|text|on|status|state|border)-[\w-]+)/g;
    for (const file of sources(src).filter((f) => /\.(tsx|css)$/.test(f) && !/\.(test|stories)\.tsx$/.test(f))) {
      const text = readFileSync(file, "utf8");
      for (const m of text.matchAll(old)) unknown.add(m[1]);
      for (const m of text.matchAll(named)) if (!colors.has(m[1])) unknown.add(m[1]);
    }
    expect([...unknown].sort()).toEqual([]);
  });

  it("nothing fades or slides", () => {
    // Every click and hover must show its result in the next frame; a transition delays what the user sees.
    const files = sources(src).filter((f) => /\.tsx$/.test(f) && !/\.(test|stories)\.tsx$/.test(f));
    expect(files.length).toBeGreaterThan(0);
    const fading = files.filter((f) => /(?<![\w-])(?:transition|duration)(?:-[\w[\]-]+)?(?=[\s"'`])/.test(readFileSync(f, "utf8")));
    expect(fading.map((f) => f.slice(src.length))).toEqual([]);
  });

  it("the page follows the system and a panel is always dark", () => {
    // Without these rules light-dark() has nothing to pick by, so every page would stay in one theme.
    expect(base).toMatch(/:root \{[^}]*color-scheme: light dark;/);
    expect(base).toMatch(/:root\[data-theme="?day"?\] \{[^}]*color-scheme: light;/);
    expect(base).toMatch(/:root\[data-theme="?night"?\] \{[^}]*color-scheme: dark;/);
    expect(base).toMatch(/\.data-panel \{[^}]*color-scheme: dark;/);
  });
});
