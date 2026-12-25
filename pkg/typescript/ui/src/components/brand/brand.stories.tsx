// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { Brand } from "./brand.js";

const meta = {
  title: "Components/Brand",
  component: Brand,
  tags: ["autodocs"],
  args: { name: "reifydb" },
} satisfies Meta<typeof Brand>;

export default meta;
type Story = StoryObj<typeof meta>;

const bird: Story["play"] = async ({ canvasElement }) => {
  // A wrong path or a broken file leaves an empty square that no unit test can see.
  const picture = new Image();
  picture.src = /url\("([^"]+)"\)/.exec(getComputedStyle(canvasElement.querySelector(".brand-bird")!).backgroundImage)?.[1] ?? "";
  await picture.decode();
  await expect(picture.naturalWidth).toBeGreaterThan(0);
};

export const Night: Story = { play: bird };
export const Day: Story = { globals: { theme: "day" }, play: bird };
export const App: Story = { args: { name: "reifydb console", className: "text-sm" } };
