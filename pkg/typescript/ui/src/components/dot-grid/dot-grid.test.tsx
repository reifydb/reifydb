// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { act, render } from "@testing-library/react";
import { afterEach, beforeEach, describe, it, expect, vi } from "vitest";
import { DotGrid } from "./dot-grid.js";

let frames: Map<number, FrameRequestCallback>;
let now: number;
let lessMotion: boolean;
let labels: string[];
let clears: number;
let schemeListeners: Set<() => void>;

function run(ms: number) {
  const end = now + ms;
  while (now < end) {
    now += 16;
    const due = [...frames.values()];
    frames.clear();
    act(() => due.forEach((frame) => frame(now)));
  }
}

beforeEach(() => {
  frames = new Map();
  now = 0;
  lessMotion = false;
  labels = [];
  clears = 0;
  schemeListeners = new Set();
  let id = 0;
  vi.spyOn(performance, "now").mockImplementation(() => now);
  vi.stubGlobal("requestAnimationFrame", (fn: FrameRequestCallback) => (frames.set(++id, fn), id));
  vi.stubGlobal("cancelAnimationFrame", (n: number) => frames.delete(n));
  vi.stubGlobal("ResizeObserver", class { observe() {} disconnect() {} });
  vi.stubGlobal("matchMedia", (query: string) => ({
    matches: query.includes("reduced-motion") && lessMotion,
    addEventListener: (_: string, fn: () => void) => query.includes("color-scheme") && schemeListeners.add(fn),
    removeEventListener: (_: string, fn: () => void) => schemeListeners.delete(fn),
  }));
  Object.defineProperty(HTMLCanvasElement.prototype, "clientWidth", { configurable: true, value: 280 });
  Object.defineProperty(HTMLCanvasElement.prototype, "clientHeight", { configurable: true, value: 140 });
  const context = new Proxy({}, {
    get: (_, key) => {
      if (key === "clearRect") return () => void clears++;
      if (key === "fillText") return (text: string) => labels.push(text);
      if (key === "measureText") return (text: string) => ({ width: text.length * 7 });
      return () => {};
    },
    set: () => true,
  });
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(context as never);
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  delete document.documentElement.dataset.theme;
});

describe("DotGrid", () => {
  it("stops drawing when nothing is lit", () => {
    // An idle grid that keeps drawing burns battery on every open tab.
    render(<DotGrid dots={[]} />);
    run(100);
    expect(clears).toBeGreaterThan(0);
    expect(frames.size).toBe(0);
  });

  it("a new dot is drawn with its label and fades out", () => {
    const { rerender } = render(<DotGrid dots={[]} />);
    run(100);
    rerender(<DotGrid dots={[{ id: 3, label: "order 3" }]} />);
    run(100);
    expect(labels).toContain("order 3");
    expect(frames.size).toBeGreaterThan(0);
    run(10_000);
    expect(frames.size).toBe(0);
  });

  it("marks only the newest dot", () => {
    const { rerender } = render(<DotGrid dots={[{ id: 1, label: "one" }]} />);
    run(50);
    labels = [];
    rerender(<DotGrid dots={[{ id: 1, label: "one" }, { id: 2, label: "two" }]} />);
    run(50);
    expect(new Set(labels)).toEqual(new Set(["two"]));
  });

  it("the same dots again light nothing", () => {
    // Parents pass a new array on every render; that alone must not look like a change.
    const { rerender } = render(<DotGrid dots={[{ id: 1, label: "one" }]} />);
    run(10_000);
    rerender(<DotGrid dots={[{ id: 1, label: "one" }]} />);
    run(100);
    expect(frames.size).toBe(0);
  });

  it("repaints when the theme changes while idle", async () => {
    // A canvas does not follow css, so without a repaint it keeps the day colours at night.
    render(<DotGrid dots={[]} />);
    run(100);
    const before = clears;
    await act(async () => {
      document.documentElement.dataset.theme = "night";
    });
    run(100);
    expect(clears).toBeGreaterThan(before);
  });

  it("repaints when the system changes while idle", () => {
    render(<DotGrid dots={[]} />);
    run(100);
    const before = clears;
    act(() => schemeListeners.forEach((notify) => notify()));
    run(100);
    expect(clears).toBeGreaterThan(before);
  });

  it("stands still for visitors who ask for less motion, but still shows the newest", () => {
    lessMotion = true;
    render(<DotGrid dots={[{ id: 1, label: "one" }]} />);
    run(100);
    expect(labels).toContain("one");
    expect(frames.size).toBe(0);
  });

  it("is decoration for screen readers and stops when it leaves the page", () => {
    const { container, unmount } = render(<DotGrid dots={[{ id: 1, label: "one" }]} />);
    expect(container.querySelector("canvas")).toHaveAttribute("aria-hidden", "true");
    unmount();
    expect(frames.size).toBe(0);
  });
});
