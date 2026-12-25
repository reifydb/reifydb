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
  args: { title: "Guest mode", children: "You are exploring with a temporary key.", action: <Button size="sm">Register</Button> },
  async play({ canvas }) {
    // The bar sticks to the top of every page, so a second line takes that space all the time.
    await expect(canvas.getByRole("status").getBoundingClientRect().height).toBeLessThanOrEqual(60);
    await expect(canvas.getByText("You are exploring with a temporary key.")).not.toBeVisible();
    await expect(canvas.getByRole("button")).toBeVisible();
  },
};

export const LongTitleOnPhone: Story = {
  globals: { viewport: { value: "phone" } },
  args: { title: "Guest session: connect a wallet to keep it." },
  async play({ canvas }) {
    // A long title must wrap beside the button, otherwise the button is pushed out of the screen.
    const text = canvas.getByText("Guest session: connect a wallet to keep it.").getBoundingClientRect();
    const button = canvas.getByRole("button").getBoundingClientRect();
    await expect(button.left).toBeGreaterThanOrEqual(text.right);
    await expect(button.right).toBeLessThanOrEqual(window.innerWidth);
  },
};
