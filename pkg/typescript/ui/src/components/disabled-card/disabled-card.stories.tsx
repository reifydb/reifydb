// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import {
  DisabledCard,
  DisabledCardBadge,
  DisabledCardDescription,
  DisabledCardHeader,
  DisabledCardIcon,
  DisabledCardTitle,
} from "./disabled-card.js";

const meta = {
  title: "Components/DisabledCard",
  component: DisabledCard,
  argTypes: {
    variant: {
      control: "select",
      options: ["coming-soon", "locked", "disabled"],
    },
  },
  tags: ["autodocs"],
} satisfies Meta<typeof DisabledCard>;

export default meta;
type Story = StoryObj<typeof meta>;

export const ComingSoon: Story = {
  args: {
    variant: "coming-soon",
    children: (
      <>
        <DisabledCardHeader>
          <DisabledCardIcon />
          <DisabledCardTitle>RSI</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>Dual EMA gain/loss momentum oscillator</DisabledCardDescription>
        <DisabledCardBadge>Coming Soon</DisabledCardBadge>
      </>
    ),
  },
};

export const Locked: Story = {
  args: {
    variant: "locked",
    children: (
      <>
        <DisabledCardHeader>
          <DisabledCardIcon />
          <DisabledCardTitle>Premium Feature</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>Upgrade to unlock advanced analytics</DisabledCardDescription>
        <DisabledCardBadge>Pro Plan</DisabledCardBadge>
      </>
    ),
  },
};

export const Disabled: Story = {
  args: {
    variant: "disabled",
    children: (
      <>
        <DisabledCardHeader>
          <DisabledCardTitle>Legacy Module</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>This feature is no longer available</DisabledCardDescription>
        <DisabledCardBadge>Deprecated</DisabledCardBadge>
      </>
    ),
  },
};

export const WithoutIcon: Story = {
  args: {
    variant: "coming-soon",
    children: (
      <>
        <DisabledCardHeader>
          <DisabledCardTitle>MACD</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>Moving Average Convergence Divergence</DisabledCardDescription>
        <DisabledCardBadge>Coming Soon</DisabledCardBadge>
      </>
    ),
  },
};

export const CustomIcon: Story = {
  args: {
    variant: "locked",
    children: (
      <>
        <DisabledCardHeader>
          <DisabledCardIcon>
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
              <path d="M12 2l3 7h7l-5.5 4.5L18 22l-6-4-6 4 1.5-8.5L2 9h7z" />
            </svg>
          </DisabledCardIcon>
          <DisabledCardTitle>Star Rating</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>Custom star icon replaces the default lock</DisabledCardDescription>
        <DisabledCardBadge>Pro</DisabledCardBadge>
      </>
    ),
  },
};

export const Minimal: Story = {
  args: {
    variant: "coming-soon",
    children: (
      <DisabledCardHeader>
        <DisabledCardIcon />
        <DisabledCardTitle>Coming soon</DisabledCardTitle>
      </DisabledCardHeader>
    ),
  },
};
