// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { DisabledTab, DisabledTabIcon, DisabledTabLabel } from "./disabled-tab.js";

const meta = {
  title: "Components/DisabledTab",
  component: DisabledTab,
  argTypes: {
    variant: {
      control: "select",
      options: ["coming-soon", "locked", "disabled"],
    },
    size: {
      control: "select",
      options: ["sm", "md"],
    },
  },
  tags: ["autodocs"],
} satisfies Meta<typeof DisabledTab>;

export default meta;
type Story = StoryObj<typeof meta>;

export const ComingSoon: Story = {
  args: {
    variant: "coming-soon",
    size: "md",
    children: (
      <>
        <DisabledTabIcon />
        <DisabledTabLabel>Raydium</DisabledTabLabel>
      </>
    ),
  },
};

export const Locked: Story = {
  args: {
    variant: "locked",
    size: "md",
    children: (
      <>
        <DisabledTabIcon />
        <DisabledTabLabel>Pro Tier</DisabledTabLabel>
      </>
    ),
  },
};

export const Disabled: Story = {
  args: {
    variant: "disabled",
    size: "md",
    children: (
      <>
        <DisabledTabIcon />
        <DisabledTabLabel>Deprecated</DisabledTabLabel>
      </>
    ),
  },
};

export const Medium: Story = {
  args: {
    size: "md",
    children: (
      <>
        <DisabledTabIcon />
        <DisabledTabLabel>Jupiter</DisabledTabLabel>
      </>
    ),
  },
};

export const Small: Story = {
  args: {
    size: "sm",
    children: (
      <>
        <DisabledTabIcon />
        <DisabledTabLabel>DCA</DisabledTabLabel>
      </>
    ),
  },
};

export const CustomIcon: Story = {
  args: {
    variant: "locked",
    size: "md",
    children: (
      <>
        <DisabledTabIcon>
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
            <path d="M12 2l3 7h7l-5.5 4.5L18 22l-6-4-6 4 1.5-8.5L2 9h7z" />
          </svg>
        </DisabledTabIcon>
        <DisabledTabLabel>Pro</DisabledTabLabel>
      </>
    ),
  },
};

export const Row: Story = {
  render: () => (
    <div className="flex gap-2">
      <DisabledTab size="md">
        <DisabledTabIcon />
        <DisabledTabLabel>Raydium</DisabledTabLabel>
      </DisabledTab>
      <DisabledTab size="md">
        <DisabledTabIcon />
        <DisabledTabLabel>Orca</DisabledTabLabel>
      </DisabledTab>
      <DisabledTab size="md">
        <DisabledTabIcon />
        <DisabledTabLabel>Meteora</DisabledTabLabel>
      </DisabledTab>
    </div>
  ),
};
