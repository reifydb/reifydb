// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { Meta, StoryObj } from "@storybook/react-vite";
import { expect, userEvent, within } from "storybook/test";
import { withRouter } from "../../../.storybook/router.js";
import { Badge } from "../badge/index.js";
import { Button } from "../button/index.js";
import { Container } from "../container/index.js";
import type { NavEntry } from "../link/index.js";
import { Menu, MenuItem } from "../menu/index.js";
import { NoticeBar } from "../notice-bar/index.js";
import { Sidebar } from "../sidebar/index.js";
import { TopBar } from "./top-bar.js";

const links: NavEntry[] = [
  { label: "Developers", items: [{ label: "Docs", href: "/docs", description: "reference" }, { label: "Examples", href: "/examples", description: "runnable" }] },
  { label: "Blog", href: "/blog" },
  { label: "GitHub", href: "https://github.com/reifydb/reifydb" },
];

const pages: NavEntry[] = Array.from({ length: 6 }, (_, group) => ({
  label: `Chapter ${group + 1}`,
  open: true,
  items: Array.from({ length: 8 }, (_, page) => ({ label: `Page ${group + 1}.${page + 1}`, href: `/docs/${group + 1}/${page + 1}` })),
}));

const meta = {
  title: "Components/TopBar",
  component: TopBar,
  parameters: { layout: "fullscreen" },
  decorators: [withRouter("/docs/1/2")],
  tags: ["autodocs"],
  args: {
    size: "site",
    brand: { name: "reifydb", href: "/" },
    links,
    right: <Button size="sm">Get started</Button>,
  },
} satisfies Meta<typeof TopBar>;

export default meta;
type Story = StoryObj<typeof meta>;

export const Site: Story = {
  async play({ canvas }) {
    // The two heights must hold in a real browser, otherwise the apps drift apart again.
    await expect(canvas.getByRole("banner").getBoundingClientRect().height).toBeCloseTo(65, 0);
    await expect(canvas.queryByRole("button", { name: "Menu" })).toBeNull();
    await expect(canvas.getByRole("button", { name: /^Switch to/ })).toBeVisible();
  },
};

export const App: Story = {
  args: {
    size: "app",
    brand: { name: "reifydb console", href: "/" },
    links: [{ label: "Projects", href: "/projects" }],
    right: <Badge>team acme</Badge>,
    account: <Menu label="Account" align="right"><MenuItem>Sign out</MenuItem></Menu>,
  },
  async play({ canvas }) {
    // An app needs the room for its own content, so its bar must stay at the low height.
    await expect(canvas.getByRole("banner").getBoundingClientRect().height).toBeCloseTo(49, 0);
  },
};

export const Day: Story = { globals: { theme: "day" } };

export const PageLook: Story = {
  args: { look: "page" },
  async play({ canvas }) {
    // On a framed page a bar in its own colour floats like a slab, so it must take the page's colour and lines.
    const bar = canvas.getByRole("banner");
    const style = getComputedStyle(bar);
    await expect(style.backgroundColor).toBe(getComputedStyle(document.documentElement).backgroundColor);
    await expect(style.borderLeftColor).toBe(style.borderBottomColor);
    await expect([style.borderLeftWidth, style.borderRightWidth]).toEqual(["1px", "1px"]);
    await expect(bar.getBoundingClientRect().height).toBeCloseTo(65, 0);
  },
};

export const OpenMenu: Story = {
  async play({ canvas }) {
    // A menu cut off by the bar or placed under the page can never be clicked.
    await userEvent.click(canvas.getByRole("button", { name: "Developers" }));
    const item = canvas.getByRole("menuitem", { name: /Examples/ });
    const box = item.getBoundingClientRect();
    await expect(item.contains(document.elementFromPoint(box.x + box.width / 2, box.y + box.height / 2))).toBe(true);
  },
};

export const Phone: Story = {
  globals: { viewport: { value: "phone" } },
  args: { pages, account: <Menu label="Account" align="right"><MenuItem>Sign out</MenuItem></Menu> },
  async play({ canvas }) {
    // Everything but the name and the account moves behind one button, otherwise the bar overflows.
    await expect(canvas.queryByRole("link", { name: "Blog" })).toBeNull();
    await expect(canvas.queryByRole("button", { name: /^Switch to/ })).toBeNull();
    await expect(canvas.getByRole("button", { name: "Account" })).toBeVisible();
    await userEvent.click(canvas.getByRole("button", { name: "Menu" }));
    const panel = within(canvas.getByRole("region", { name: "Menu" }));
    await expect(panel.getByRole("button", { name: /^Switch to/ })).toBeVisible();
    await expect(panel.getByRole("button", { name: "Get started" })).toBeVisible();
    for (const link of panel.getAllByRole("link")) {
      await expect(link.getBoundingClientRect().height, link.textContent ?? "").toBeGreaterThanOrEqual(44);
    }
    // A long page list must scroll inside the panel, otherwise its last pages can never be reached.
    const last = panel.getByRole("link", { name: "GitHub" });
    last.scrollIntoView({ block: "nearest" });
    await expect(last.getBoundingClientRect().bottom).toBeLessThanOrEqual(window.innerHeight);
    await expect(canvas.getByRole("link", { name: "reifydb" }).getBoundingClientRect().top).toBeGreaterThanOrEqual(0);
  },
};

export const WithNoticeAndSidebar: Story = {
  args: {
    pages,
    children: <NoticeBar title="Guest mode" action={<Button size="sm">Register</Button>}>You are exploring with a temporary key.</NoticeBar>,
  },
  render: (args) => (
    <>
      <TopBar {...args} />
      <div className="flex">
        <Sidebar label="Docs" items={pages} />
        <main className="h-[3000px] flex-1 p-6">Page</main>
      </div>
    </>
  ),
  async play({ canvas }) {
    // The bar grows with a notice; a fixed offset would hide the first pages of the list behind it.
    window.scrollTo(0, 1000);
    const bar = canvas.getByRole("banner").getBoundingClientRect();
    const list = canvas.getByRole("navigation", { name: "Docs" }).getBoundingClientRect();
    await expect(bar.top).toBeCloseTo(0, 0);
    await expect(list.top).toBeGreaterThanOrEqual(bar.bottom - 1);
    await expect(list.bottom).toBeLessThanOrEqual(window.innerHeight + 1);
  },
};

const linesUp = (width: "wide" | "narrow", viewport: string): Story => ({
  globals: { viewport: { value: viewport } },
  args: { width, children: <NoticeBar title="Guest mode" /> },
  render: (args) => (
    <>
      <TopBar {...args} />
      <Container width={width}><p>Page</p></Container>
    </>
  ),
  async play({ canvas }) {
    // The bar computes its own edges, so a change of the page container would silently push them apart.
    const page = canvas.getByText("Page").getBoundingClientRect().left;
    await expect(canvas.getByRole("link", { name: "reifydb" }).getBoundingClientRect().left).toBeCloseTo(page, 0);
    await expect(canvas.getByText("Guest mode").getBoundingClientRect().left).toBeCloseTo(page, 0);
  },
});

export const WideLinesUp = linesUp("wide", "wide");
export const WideLinesUpOnPhone = linesUp("wide", "phone");
export const NarrowLinesUp = linesUp("narrow", "desktop");
