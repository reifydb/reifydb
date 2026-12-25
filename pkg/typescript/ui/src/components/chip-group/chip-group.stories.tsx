// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useState } from "react";
import { expect } from "storybook/test";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { Badge } from "../badge/index.js";
import { ChipGroup } from "./chip-group.js";

const meta = {
  title: "Components/ChipGroup",
  component: ChipGroup,
  tags: ["autodocs"],
} satisfies Meta<typeof ChipGroup>;

export default meta;
type Story = StoryObj<typeof meta>;

export const TimeWindows: Story = {
  args: {
    options: [
      { value: "5m", label: "5m" },
      { value: "1h", label: "1h" },
      { value: "4h", label: "4h" },
      { value: "1d", label: "1d" },
    ],
    value: "1h",
  },
};

export const Filters: Story = {
  args: {
    options: [
      { value: "all", label: "All tables" },
      { value: "active", label: "Active" },
      { value: "pending", label: "Pending" },
      { value: "subscribed", label: "EphemeralSubscriptionSubscribed" },
    ],
    value: "all",
  },
};

export const Interactive: Story = {
  render: () => {
    const [value, setValue] = useState("queries");
    return (
      <ChipGroup
        options={[
          { value: "queries", label: "Queries" },
          { value: "mutations", label: "Mutations" },
          { value: "subscriptions", label: "Subscriptions" },
        ]}
        value={value}
        onChange={setValue}
      />
    );
  },
};

export const OnPhone: Story = {
  globals: { viewport: { value: "phone" } },
  args: {
    options: [
      { value: "typescript", label: "TypeScript" },
      { value: "rust", label: <>Rust <Badge variant="coming-soon">Coming soon</Badge></> },
      { value: "python", label: <>Python <Badge variant="coming-soon">Coming soon</Badge></> },
      { value: "go", label: "Go", disabled: true },
    ],
    value: "typescript",
  },
  async play({ canvas }) {
    // Round chips next to square buttons look like another product, so the corners must match.
    for (const chip of canvas.getAllByRole("button")) {
      await expect(getComputedStyle(chip).borderRadius).toBe("2px");
      await expect(getComputedStyle(chip).fontFamily).toContain("Mono");
      await expect(chip.getBoundingClientRect().right).toBeLessThanOrEqual(window.innerWidth);
    }
  },
};
