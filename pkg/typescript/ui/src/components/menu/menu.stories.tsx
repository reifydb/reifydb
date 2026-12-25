// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent } from "storybook/test";
import { withRouter } from "../../../.storybook/router.js";
import { Menu, MenuItem } from "./menu.js";

const meta = {
  title: "Components/Menu",
  component: Menu,
  decorators: [withRouter("/binance/spot")],
  tags: ["autodocs"],
  args: { label: "Developers" },
} satisfies Meta<typeof Menu>;

export default meta;
type Story = StoryObj<typeof meta>;

const open: Story["play"] = async ({ canvas, args }) => {
  await userEvent.click(canvas.getByRole("button", { name: args.label }));
  await expect(canvas.getByRole("menu")).toBeVisible();
};

export const Links: Story = {
  args: { items: [{ label: "Docs", href: "/docs", description: "reference" }, { label: "Examples", href: "/examples", description: "runnable" }] },
  play: open,
};

export const Groups: Story = {
  args: {
    label: "Services",
    items: [
      { label: "binance", items: [{ label: "spot", href: "/binance/spot" }, { label: "futures", description: "soon" }] },
      { label: "solana", items: [{ label: "pool", href: "/solana/pool" }] },
    ],
  },
  play: open,
};

export const Account: Story = {
  args: {
    label: "Guest session",
    trigger: <span className="flex size-8 items-center justify-center rounded-sm border border-border-default bg-bg-tertiary font-mono text-xs font-bold">G</span>,
    children: <><MenuItem href="/register">Create account</MenuItem><MenuItem onSelect={() => {}}>Sign out</MenuItem></>,
  },
  play: open,
};

export const RightEdge: Story = {
  args: { align: "right", items: [{ label: "A long entry that is wider than its button", href: "/a" }] },
  globals: { viewport: { value: "phone" } },
  decorators: [(Story) => <div className="flex justify-end"><Story /></div>],
  async play(context) {
    // A menu at the edge of a phone must open inwards, otherwise its text is cut off.
    await open(context);
    const box = context.canvas.getByRole("menu").getBoundingClientRect();
    await expect(box.left).toBeGreaterThanOrEqual(0);
    await expect(box.right).toBeLessThanOrEqual(window.innerWidth);
  },
};
