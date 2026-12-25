// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { Button } from "../button/index.js";
import { NoticeBar } from "./notice-bar.js";

const meta = {
  title: "Components/NoticeBar",
  component: NoticeBar,
  parameters: { layout: "fullscreen" },
  tags: ["autodocs"],
  args: {
    title: "You are working as a guest.",
    children: "Connect a wallet to keep this workspace; it is only reachable from this browser until you do.",
    action: <Button size="sm">Connect wallet</Button>,
  },
} satisfies Meta<typeof NoticeBar>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Guest: Story = {
  async play({ canvas }) {
    // On a wide window the button must share the line with the text, otherwise the band grows for nothing.
    const text = canvas.getByText("You are working as a guest.").getBoundingClientRect();
    const button = canvas.getByRole("button").getBoundingClientRect();
    await expect(button.left).toBeGreaterThan(text.right);
    await expect(button.top).toBeLessThan(text.bottom);
  },
};

export const Day: Story = { globals: { theme: "day" } };
export const TitleOnly: Story = { args: { children: undefined, action: undefined } };

export const Phone: Story = {
  globals: { viewport: { value: "phone" } },
  async play({ canvas }) {
    // On a phone the button must go below the text, otherwise the text is squeezed to one word a line.
    const text = canvas.getByText("You are working as a guest.").getBoundingClientRect();
    await expect(canvas.getByRole("button").getBoundingClientRect().top).toBeGreaterThanOrEqual(text.bottom);
  },
};
