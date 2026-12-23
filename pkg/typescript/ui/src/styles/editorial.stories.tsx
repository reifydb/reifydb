// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";

const meta = {
  title: "Styles/Editorial classes",
} satisfies Meta;

export default meta;
type Story = StoryObj<typeof meta>;

export const Eyebrow: Story = {
  render: () => <p className="eyebrow uppercase">The backend platform for you and your agents</p>,
};

export const Label: Story = {
  render: () => <span className="label text-text-muted">market::trades</span>,
};

export const LinkAccent: Story = {
  render: () => (
    <a className="link-accent" href="#docs">
      Read the docs
    </a>
  ),
};

export const Dialog: Story = {
  render: () => <div className="dialog max-w-sm p-4">A figure or table in a dialog frame.</div>,
};
