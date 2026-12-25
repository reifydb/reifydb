// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, waitFor } from "storybook/test";
import { DotGrid } from "./dot-grid.js";

const meta = {
  title: "Components/DotGrid",
  component: DotGrid,
  tags: ["autodocs"],
  args: { className: "h-60 w-full", dots: [{ id: 1, label: "SOL 142.10" }, { id: 2, label: "BTC 98,200" }] },
} satisfies Meta<typeof DotGrid>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Default: Story = {
  async play({ canvasElement }) {
    // jsdom has no canvas, so only a browser can tell an empty grid from a drawn one.
    const grid = canvasElement.querySelector("canvas")!;
    await waitFor(() => expect(grid.getContext("2d")!.getImageData(0, 0, grid.width, grid.height).data.some((value) => value !== 0)).toBe(true));
  },
};
