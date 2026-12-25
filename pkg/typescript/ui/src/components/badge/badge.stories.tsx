// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { ChipGroup } from "../chip-group/index.js";
import { Badge } from "./badge.js";

const meta = {
  title: "Components/Badge",
  component: Badge,
  argTypes: {
    variant: {
      control: "select",
      options: ["active", "inactive", "coming-soon", "default", "signal", "success", "danger", "warning"],
    },
  },
  tags: ["autodocs"],
} satisfies Meta<typeof Badge>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Default: Story = {
  args: { children: "Default" },
};

export const Active: Story = {
  args: { children: "Active", variant: "active" },
};

export const Success: Story = {
  args: { children: "Connected", variant: "success" },
};

export const Danger: Story = {
  args: { children: "Error", variant: "danger" },
};

export const Warning: Story = {
  args: { children: "Pending", variant: "warning" },
};

export const Signal: Story = {
  args: { children: "Signal", variant: "signal" },
};

export const Inactive: Story = {
  args: { children: "Offline", variant: "inactive" },
};

export const ComingSoon: Story = {
  args: { children: "Coming Soon", variant: "coming-soon" },
};

export const Kinds: Story = {
  args: { children: "" },
  render: () => (
    <div className="flex flex-wrap items-center gap-2 text-2xl">
      {(["active", "inactive", "coming-soon", "default", "signal", "success", "danger", "warning", "outline"] as const).map((kind) => (
        <Badge key={kind} variant={kind}>{kind}</Badge>
      ))}
    </div>
  ),
  async play({ canvas }) {
    // A badge that takes the size of the text around it reads as part of the page title.
    const looks = ["active", "coming-soon", "success", "warning", "outline"].map((kind) => {
      const badge = canvas.getByText(kind);
      const style = getComputedStyle(badge);
      return [style.fontSize, style.borderTopWidth, style.borderTopLeftRadius, style.backgroundColor, badge.getBoundingClientRect().height].join(" ");
    });
    await expect(new Set(looks).size).toBe(1);
    await expect(looks[0]).toBe("11px 1px 2px rgba(0, 0, 0, 0) 18");
  },
};

export const InsideAChoice: Story = {
  args: { children: "" },
  render: () => (
    <ChipGroup
      options={[{ value: "ts", label: "TypeScript" }, { value: "rust", label: <>Rust <Badge variant="coming-soon">Coming soon</Badge></> }]}
      value="ts"
      onChange={() => {}}
    />
  ),
  async play({ canvas }) {
    // A badge taller than the text would make one button of a row stick out.
    const heights = canvas.getAllByRole("button").map((button) => button.getBoundingClientRect().height);
    await expect(new Set(heights).size).toBe(1);
  },
};
