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
    // A pressed button without a changed page means the theme rules no longer match the attribute.
    const ground = () => getComputedStyle(document.documentElement).backgroundColor;
    await userEvent.click(canvas.getByRole("button", { name: "day" }));
    const day = ground();
    await userEvent.click(canvas.getByRole("button", { name: "night" }));
    await expect(ground()).not.toBe(day);
  },
};
