// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { SectionHeader } from "./section-header.js";
import { Badge } from "../badge/badge.js";
import { Button } from "../button/index.js";

const meta = {
  title: "Components/SectionHeader",
  component: SectionHeader,
  tags: ["autodocs"],
} satisfies Meta<typeof SectionHeader>;

export default meta;
type Story = StoryObj<typeof meta>;

export const AppTitle: Story = {
  args: { size: "app", title: "api.example.com", tag: <Badge variant="active">up</Badge>, badge: <Button size="sm">Edit</Button> },
};
export const AppTitleOnPhone: Story = {
  args: { size: "app", title: "https://a-very-long-host-name.internal.example.com/health", tag: <Badge variant="active">up</Badge>, badge: <Button size="sm">Edit</Button> },
  globals: { viewport: { value: "phone" } },
};
export const SectionTitle: Story = { args: { size: "section", eyebrow: "plans", title: "Pricing", text: "Pay for what you use." } };
export const PageTitle: Story = { args: { size: "page", title: "Swap to candle", text: "Trades in, one candle per minute out." } };
export const PageTitleOnPhone: Story = { ...PageTitle, globals: { viewport: { value: "phone" } } };
