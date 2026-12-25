// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { SectionHeader } from "./section-header.js";
import { Badge } from "../badge/badge.js";

const meta = {
  title: "Components/SectionHeader",
  component: SectionHeader,
  tags: ["autodocs"],
} satisfies Meta<typeof SectionHeader>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Default: Story = {
  args: {
    title: "Table schema",
  },
};

export const WithBadge: Story = {
  args: {
    title: "Recent queries",
    badge: <Badge variant="active">3 active</Badge>,
  },
};

export const WithLiveBadge: Story = {
  args: {
    title: "Active subscriptions",
    badge: (
      <Badge variant="active">
        <span className="status-dot status-dot-connected !h-1.5 !w-1.5" />
        live
      </Badge>
    ),
  },
};

export const SectionTitle: Story = { args: { size: "section", eyebrow: "plans", title: "Pricing", text: "Pay for what you use." } };
export const PageTitle: Story = { args: { size: "page", title: "Swap to candle", text: "Trades in, one candle per minute out." } };
export const PageTitleOnPhone: Story = { ...PageTitle, globals: { viewport: { value: "phone" } } };
