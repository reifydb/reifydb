// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { Frame } from "./frame.js";

const meta = {
  title: "Components/Frame",
  component: Frame,
  tags: ["autodocs"],
} satisfies Meta<typeof Frame>;

export default meta;
type Story = StoryObj<typeof meta>;

export const WithLegend: Story = {
  args: {
    legend: "Only changes",
    children: <p>A box drawn with the strong rule, its legend cut into the top line.</p>,
  },
};

export const Core: Story = {
  args: {
    legend: "Facts",
    tone: "core",
    children: <p>The one dark box per page.</p>,
  },
};

export const NoLegend: Story = {
  args: {
    children: <p>A plain ruled box.</p>,
  },
};
