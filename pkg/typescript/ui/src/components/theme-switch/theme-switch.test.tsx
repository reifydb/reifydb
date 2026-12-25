// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { act, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, it, expect, vi } from "vitest";
import { ThemeSwitch } from "./theme-switch.js";

const root = document.documentElement;
let systemIsDark = false;
let listeners = new Set<() => void>();

const setSystem = (dark: boolean) => act(() => {
  systemIsDark = dark;
  listeners.forEach((notify) => notify());
});

beforeEach(() => {
  localStorage.clear();
  delete root.dataset.theme;
  systemIsDark = false;
  listeners = new Set();
  vi.stubGlobal("matchMedia", () => ({
    get matches() {
      return systemIsDark;
    },
    addEventListener: (_: string, fn: () => void) => listeners.add(fn),
    removeEventListener: (_: string, fn: () => void) => listeners.delete(fn),
  }));
});

describe("ThemeSwitch", () => {
  it("is one button that says what a click gives", async () => {
    // An icon alone tells a screen reader nothing, so the name must follow the theme.
    render(<ThemeSwitch />);
    await userEvent.click(screen.getByRole("button", { name: "Switch to night" }));
    expect(root.dataset.theme).toBe("night");
    expect(screen.getAllByRole("button")).toHaveLength(1);
    expect(screen.getByRole("button", { name: "Switch to day" })).toBeInTheDocument();
  });

  it.each([[false, "night"], [true, "day"]])("flipping back lets the system lead again (dark: %s)", async (dark, other) => {
    // One stray click must never cut a visitor off from the setting of their computer for good.
    systemIsDark = dark;
    render(<ThemeSwitch />);
    await userEvent.click(screen.getByRole("button"));
    expect(root.dataset.theme).toBe(other);
    await userEvent.click(screen.getByRole("button"));
    expect(root.dataset.theme).toBeUndefined();
    setSystem(!dark);
    expect(screen.getByRole("button", { name: `Switch to ${dark ? "night" : "day"}` })).toBeInTheDocument();
  });

  it("still changes the page when the system has caught up with the choice", async () => {
    // Forced night on a computer that is now dark too: a click that only follows the system changes nothing.
    render(<ThemeSwitch />);
    await userEvent.click(screen.getByRole("button", { name: "Switch to night" }));
    setSystem(true);
    await userEvent.click(screen.getByRole("button", { name: "Switch to day" }));
    expect(root.dataset.theme).toBe("day");
  });

  it("does not submit a form around it", async () => {
    // A button without a type submits, so a switch inside a form would send it.
    const onSubmit = vi.fn((e) => e.preventDefault());
    render(<form onSubmit={onSubmit}><ThemeSwitch /></form>);
    await userEvent.click(screen.getByRole("button"));
    expect(onSubmit).not.toHaveBeenCalled();
  });
});
