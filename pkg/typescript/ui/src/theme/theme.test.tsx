// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { act, renderHook } from "@testing-library/react";
import { renderToString } from "react-dom/server";
import { afterEach, beforeEach, describe, it, expect, vi } from "vitest";
import { THEME_SCRIPT, THEME_STORAGE_KEY, useTheme } from "./theme.js";

const root = document.documentElement;
let systemIsDark = false;
let listeners = new Set<() => void>();

function setSystem(dark: boolean) {
  systemIsDark = dark;
  listeners.forEach((notify) => notify());
}

function firstPaint() {
  new Function(THEME_SCRIPT)();
  return root.dataset.theme;
}

beforeEach(() => {
  localStorage.clear();
  delete root.dataset.theme;
  systemIsDark = false;
  listeners = new Set();
  vi.stubGlobal("matchMedia", (query: string) => ({
    get matches() {
      return query.includes("dark") === systemIsDark;
    },
    media: query,
    addEventListener: (_: string, fn: () => void) => listeners.add(fn),
    removeEventListener: (_: string, fn: () => void) => listeners.delete(fn),
  }));
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe("THEME_SCRIPT", () => {
  it.each(["day", "night"])("applies a saved %s before the first paint", (choice) => {
    // Without this the page paints in the wrong theme first and flashes.
    localStorage.setItem(THEME_STORAGE_KEY, choice);
    expect(firstPaint()).toBe(choice);
  });

  it.each([null, "system", "purple", "<b>"])("leaves the system in charge for a saved %s", (saved) => {
    // An unknown value must not reach the attribute, otherwise neither theme rule matches it.
    expect(THEME_SCRIPT).not.toBe("");
    if (saved !== null) localStorage.setItem(THEME_STORAGE_KEY, saved);
    expect(firstPaint()).toBeUndefined();
  });

  it("does not break the page when storage is blocked", () => {
    // Private windows can throw on storage; an error in the head script must never stop the page.
    expect(THEME_SCRIPT).not.toBe("");
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("blocked");
    });
    expect(firstPaint).not.toThrow();
  });

  it("cannot close its own script tag", () => {
    // The text is pasted into the head, so a closing tag inside it would end the script early.
    expect(THEME_SCRIPT).not.toBe("");
    expect(THEME_SCRIPT.toLowerCase()).not.toContain("</script");
  });
});

describe("useTheme", () => {
  it("a choice changes the page and survives a reload", () => {
    const { result } = renderHook(() => useTheme());
    act(() => result.current.set("night"));
    expect(result.current).toMatchObject({ choice: "night", resolved: "night" });
    expect(root.dataset.theme).toBe("night");
    delete root.dataset.theme;
    expect(firstPaint()).toBe("night");
  });

  it("system follows the system while the page is open", () => {
    // Charts repaint on resolved, so a missed system change leaves them in the old colours.
    const { result } = renderHook(() => useTheme());
    expect(result.current).toMatchObject({ choice: "system", resolved: "day" });
    act(() => setSystem(true));
    expect(result.current).toMatchObject({ choice: "system", resolved: "night" });
  });

  it("a forced choice ignores the system", () => {
    const { result } = renderHook(() => useTheme());
    act(() => result.current.set("day"));
    act(() => setSystem(true));
    expect(result.current.resolved).toBe("day");
  });

  it("going back to system removes the forced theme", () => {
    const { result } = renderHook(() => useTheme());
    act(() => result.current.set("night"));
    act(() => result.current.set("system"));
    expect(root.dataset.theme).toBeUndefined();
    expect(result.current.resolved).toBe("day");
    expect(firstPaint()).toBeUndefined();
  });

  it("every user of the hook sees the same choice", () => {
    // The switch sits in the header and the charts elsewhere; both must move together.
    const header = renderHook(() => useTheme());
    const chart = renderHook(() => useTheme());
    act(() => header.result.current.set("night"));
    expect(chart.result.current.resolved).toBe("night");
  });

  it("the choice still works when storage is blocked", () => {
    vi.spyOn(Storage.prototype, "getItem").mockImplementation(() => {
      throw new Error("blocked");
    });
    vi.spyOn(Storage.prototype, "setItem").mockImplementation(() => {
      throw new Error("blocked");
    });
    const { result } = renderHook(() => useTheme());
    act(() => result.current.set("night"));
    expect(root.dataset.theme).toBe("night");
  });

  it("prerendered output is the same for every visitor", () => {
    // Server output that depends on a saved choice breaks hydration for everyone else.
    const Probe = () => {
      const { choice, resolved } = useTheme();
      return <p>{`${choice} ${resolved}`}</p>;
    };
    const before = renderToString(<Probe />);
    localStorage.setItem(THEME_STORAGE_KEY, "night");
    systemIsDark = true;
    expect(renderToString(<Probe />)).toBe(before);
  });
});
