// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent } from "storybook/test";
import { ThemeSwitch } from "./theme-switch.js";

const meta = {
  title: "Components/ThemeSwitch",
  component: ThemeSwitch,
  tags: ["autodocs"],
  beforeEach: () => () => localStorage.clear(),
} satisfies Meta<typeof ThemeSwitch>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Default: Story = {
  async play({ canvas }) {
    // A new label without a changed page means the theme rules no longer match the attribute.
    const ground = () => getComputedStyle(document.documentElement).backgroundColor;
    const night = ground();
    await userEvent.click(canvas.getByRole("button", { name: "Switch to day" }));
    await expect(ground()).not.toBe(night);
    await expect(canvas.getByRole("button", { name: "Switch to night" })).toBeVisible();
  },
};

const drawn = (canvasElement: HTMLElement) =>
  [...canvasElement.querySelectorAll("[data-icon]")]
    .filter((icon) => getComputedStyle(icon).stroke !== "rgba(0, 0, 0, 0)")
    .map((icon) => icon.getAttribute("data-icon"));

export const Night: Story = {
  globals: { theme: "night" },
  async play({ canvasElement }) {
    // Css picks the icon, otherwise a prerendered page shows the wrong one until its scripts run.
    await expect(drawn(canvasElement)).toEqual(["sun"]);
  },
};

export const Day: Story = {
  globals: { theme: "day" },
  async play({ canvasElement }) {
    // Css picks the icon, otherwise a prerendered page shows the wrong one until its scripts run.
    await expect(drawn(canvasElement)).toEqual(["moon"]);
  },
};
