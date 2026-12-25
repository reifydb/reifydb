// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { withRouter } from "../../../.storybook/router.js";
import { Sidebar } from "./sidebar.js";

const meta = {
  title: "Components/Sidebar",
  component: Sidebar,
  parameters: { layout: "fullscreen" },
  decorators: [withRouter("/docs/rql/filter")],
  tags: ["autodocs"],
  args: {
    label: "Docs",
    items: [
      { label: "Overview", href: "/docs" },
      { label: "RQL", items: [{ label: "filter", href: "/docs/rql/filter" }, { label: "Windows", items: [{ label: "tumbling", href: "/docs/rql/tumbling" }] }] },
      { label: "Operate", items: [{ label: "Backup", href: "/docs/backup" }] },
    ],
  },
} satisfies Meta<typeof Sidebar>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Pages: Story = {
  async play({ canvas }) {
    // Long page names must wrap or be cut inside the fixed width, never widen the list.
    await expect(canvas.getByRole("navigation", { name: "Docs" }).getBoundingClientRect().width).toBeCloseTo(240, 0);
  },
};

export const Day: Story = { globals: { theme: "day" } };

export const WithShortText: Story = {
  args: {
    label: "Examples",
    items: [
      { label: "Swap to candle", href: "/examples?id=candle", description: "Trades in, one candle per minute out.", current: true },
      { label: "Top movers with a name that does not fit on one line", href: "/examples?id=movers", description: "A ranked view that keeps itself up to date while trades arrive." },
    ],
  },
};

export const Phone: Story = {
  globals: { viewport: { value: "phone" } },
  async play({ canvas }) {
    // On a phone the top bar shows this list; a second copy here would push the page aside.
    await expect(canvas.queryByRole("navigation", { name: "Docs" })).toBeNull();
  },
};

export const ScrollsToCurrent: Story = {
  decorators: [withRouter("/docs/60")],
  args: { items: Array.from({ length: 80 }, (_, i) => ({ label: `Page ${i}`, href: `/docs/${i}` })) },
  async play({ canvas }) {
    // Arriving from a link deep in the docs, the reader must see where they are without scrolling.
    const box = canvas.getByRole("link", { current: "page" }).getBoundingClientRect();
    await expect(box.top).toBeGreaterThanOrEqual(0);
    await expect(box.bottom).toBeLessThanOrEqual(window.innerHeight);
    await expect(window.scrollY).toBe(0);
  },
};
