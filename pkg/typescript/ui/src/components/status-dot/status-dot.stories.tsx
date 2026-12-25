// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { StatusDot } from "./status-dot.js";

const meta = {
  title: "Components/StatusDot",
  component: StatusDot,
  tags: ["autodocs"],
  args: { tone: "success", label: "up" },
} satisfies Meta<typeof StatusDot>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Tones: Story = {
  render: () => (
    <div className="flex gap-3">
      <StatusDot tone="success" label="up" />
      <StatusDot tone="warning" label="degraded" />
      <StatusDot tone="danger" label="down" />
      <StatusDot tone="idle" label="unknown" />
    </div>
  ),
  async play({ canvas }) {
    // Two tones in the same colour would make a broken monitor look like a healthy one.
    const colours = canvas.getAllByRole("img").map((dot) => getComputedStyle(dot).backgroundColor);
    await expect(new Set(colours).size).toBe(4);
    await expect(colours).not.toContain("rgba(0, 0, 0, 0)");
  },
};

export const Down: Story = { args: { tone: "danger", label: "down", pulse: true } };
export const Small: Story = { args: { size: "sm" } };
