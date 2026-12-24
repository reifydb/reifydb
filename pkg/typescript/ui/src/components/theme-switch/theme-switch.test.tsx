// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, it, expect, vi } from "vitest";
import { ThemeSwitch } from "./theme-switch.js";

beforeEach(() => {
  localStorage.clear();
  delete document.documentElement.dataset.theme;
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }));
});

describe("ThemeSwitch", () => {
  it("offers system, day and night, with the current one marked", async () => {
    // Colour alone must not carry the state, so screen readers need aria-pressed.
    render(<ThemeSwitch />);
    const buttons = screen.getAllByRole("button");
    expect(buttons.map((b) => b.textContent)).toEqual(["system", "day", "night"]);
    expect(buttons[0]).toHaveAttribute("aria-pressed", "true");
    await userEvent.click(buttons[2]);
    expect(document.documentElement.dataset.theme).toBe("night");
    expect(buttons.map((b) => b.getAttribute("aria-pressed"))).toEqual(["false", "false", "true"]);
  });

  it("does not submit a form around it", async () => {
    // A button without a type submits, so a switch inside a form would send it.
    const onSubmit = vi.fn((e) => e.preventDefault());
    render(<form onSubmit={onSubmit}><ThemeSwitch /></form>);
    await userEvent.click(screen.getByText("night"));
    expect(onSubmit).not.toHaveBeenCalled();
  });
});
