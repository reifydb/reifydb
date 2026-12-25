// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect } from "storybook/test";
import { Card, CardHeader, CardTitle, CardDescription } from "./card.js";

const meta = {
  title: "Components/Card",
  component: Card,
  tags: ["autodocs"],
} satisfies Meta<typeof Card>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Default: Story = {
  args: {
    children: "Card content goes here",
  },
};

export const WithHeader: Story = {
  render: () => (
    <Card>
      <CardHeader>
        <CardTitle>Card Title</CardTitle>
        <CardDescription>A short description of this card.</CardDescription>
      </CardHeader>
      <p className="text-sm text-text-secondary">Card body content goes here.</p>
    </Card>
  ),
};

export const HeaderLooks: Story = {
  args: { children: "" },
  render: () => (
    <>
      <Card><CardHeader><CardTitle>Plain</CardTitle></CardHeader></Card>
      <Card pad="none"><CardHeader look="line"><CardTitle>Line</CardTitle></CardHeader></Card>
      <Card pad="none"><CardHeader look="inset"><CardTitle>Inset</CardTitle></CardHeader></Card>
    </>
  ),
  async play({ canvas }) {
    // Titles that start at different spots make a page of boxes look crooked.
    const titles = ["Plain", "Line", "Inset"].map((name) => canvas.getByRole("heading", { name }));
    await expect(new Set(titles.map((title) => title.getBoundingClientRect().left)).size).toBe(1);
    await expect(titles.map((title) => getComputedStyle(title).fontSize)).toEqual(["16px", "16px", "16px"]);
    await expect(titles.map((title) => getComputedStyle(title.parentElement!).borderBottomWidth)).toEqual(["0px", "1px", "0px"]);
  },
};

export const LongHeader: Story = {
  args: { children: "" },
  render: () => (
    <Card pad="none" className="max-w-60">
      <CardHeader look="line" right={<span>last five minutes</span>}><CardTitle>Recent high fee transactions</CardTitle></CardHeader>
    </Card>
  ),
  async play({ canvas }) {
    // On a phone the right side must drop below the title, otherwise it is pushed out of the box.
    const title = canvas.getByRole("heading").getBoundingClientRect();
    await expect(canvas.getByText("last five minutes").getBoundingClientRect().top).toBeGreaterThanOrEqual(title.bottom);
  },
};

export const CustomClassName: Story = {
  args: {
    children: "Custom styled card",
    className: "max-w-sm",
  },
};

export const Pads: Story = {
  args: { children: "" },
  render: () => <>{(["none", "sm", "md"] as const).map((pad) => <Card key={pad} pad={pad}>{pad}</Card>)}</>,
  async play({ canvas }) {
    // A table card that keeps its space inside has a wide empty frame around every row.
    const space = (text: string) => getComputedStyle(canvas.getByText(text)).padding;
    await expect(["none", "sm", "md"].map(space)).toEqual(["0px", "16px", "24px"]);
  },
};

export const PageStyles: Story = {
  args: { children: "Choose", className: "border-dotted border-action bg-bg-primary" },
  async play({ canvas }) {
    // The look of the box must lose against the page, otherwise a chosen plan can never be marked.
    const style = getComputedStyle(canvas.getByText("Choose"));
    await expect(style.borderTopStyle).toBe("dotted");
    await expect(style.backgroundColor).toBe(getComputedStyle(document.documentElement).backgroundColor);
  },
};

export const Dark: Story = {
  globals: { theme: "day" },
  args: { children: "" },
  render: () => <><Card dark>data</Card><Card>text</Card></>,
  async play({ canvas }) {
    // Live data stays on a dark panel by day, with letters that can be read on it.
    const of = (text: string) => getComputedStyle(canvas.getByText(text));
    await expect(of("data").backgroundColor).not.toBe(of("text").backgroundColor);
    await expect(of("data").color).not.toBe(of("text").color);
  },
};
