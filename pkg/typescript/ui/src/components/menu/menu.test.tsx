// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { LinkProvider, type AppLinkProps, type NavEntry } from "../link/index.js";
import { Menu, MenuItem } from "./menu.js";

const items: NavEntry[] = [{ label: "Docs", href: "/docs" }, { label: "Examples", href: "/examples" }, { label: "Blog", href: "/blog" }];
const button = () => screen.getByRole("button", { name: "Developers" });
const item = (name: string) => screen.getByRole("menuitem", { name });

describe("Menu", () => {
  it("opens by click, not by moving the mouse over it", async () => {
    // Opening on hover is what made the old menu useless on touch screens.
    render(<Menu label="Developers" items={items} />);
    await userEvent.hover(button());
    expect(screen.queryByRole("menu")).toBeNull();
    expect(button()).toHaveAttribute("aria-expanded", "false");
    await userEvent.click(button());
    expect(screen.getByRole("menu")).toBeInTheDocument();
    expect(button()).toHaveAttribute("aria-expanded", "true");
    await userEvent.click(button());
    expect(screen.queryByRole("menu")).toBeNull();
  });

  it.each(["{Enter}", " ", "{ArrowDown}"])("opens with the key %s and moves into the list", async (key) => {
    // If the focus stays on the button, the arrows have nothing to move through.
    render(<Menu label="Developers" items={items} />);
    button().focus();
    await userEvent.keyboard(key);
    expect(item("Docs")).toHaveFocus();
  });

  it("walks with the arrows and never gets stuck at an end", async () => {
    render(<Menu label="Developers" items={items} />);
    button().focus();
    await userEvent.keyboard("{ArrowDown}{ArrowDown}");
    expect(item("Examples")).toHaveFocus();
    await userEvent.keyboard("{End}");
    expect(item("Blog")).toHaveFocus();
    await userEvent.keyboard("{ArrowDown}");
    expect(item("Docs")).toHaveFocus();
    await userEvent.keyboard("{ArrowUp}");
    expect(item("Blog")).toHaveFocus();
    await userEvent.keyboard("{Home}");
    expect(item("Docs")).toHaveFocus();
  });

  it("Escape closes it and gives the focus back", async () => {
    // Without this a keyboard user is thrown to the top of the page.
    render(<Menu label="Developers" items={items} />);
    button().focus();
    await userEvent.keyboard("{Enter}{Escape}");
    expect(screen.queryByRole("menu")).toBeNull();
    expect(button()).toHaveFocus();
  });

  it("closes on a click outside and on Tab", async () => {
    render(<><Menu label="Developers" items={items} /><button>other</button></>);
    await userEvent.click(button());
    await userEvent.click(screen.getByRole("button", { name: "other" }));
    expect(screen.queryByRole("menu")).toBeNull();
    button().focus();
    await userEvent.keyboard("{Enter}{Tab}");
    expect(screen.queryByRole("menu")).toBeNull();
  });

  it("closes after a link is chosen", async () => {
    // Pages change without a reload, so an open menu would stay over the new page.
    const Link = ({ href, onClick, ...rest }: AppLinkProps) => <a href={href} onClick={(event) => { event.preventDefault(); onClick?.(); }} {...rest} />;
    render(<LinkProvider link={Link} path="/docs"><Menu label="Developers" items={items} /></LinkProvider>);
    await userEvent.click(button());
    expect(item("Docs")).toHaveAttribute("aria-current", "page");
    await userEvent.click(item("Blog"));
    expect(screen.queryByRole("menu")).toBeNull();
  });

  it("shows groups with their name and skips entries that have no page yet", async () => {
    // An entry marked "soon" must be readable, but never clickable or reachable by arrows.
    render(<Menu label="Developers" items={[{ label: "binance", items: [{ label: "futures", description: "soon" }, { label: "spot", href: "/spot" }] }]} />);
    button().focus();
    await userEvent.keyboard("{Enter}");
    expect(screen.getByRole("group", { name: "binance" })).toHaveTextContent("soon");
    expect(screen.queryByRole("menuitem", { name: /futures/ })).toBeNull();
    expect(item("spot")).toHaveFocus();
  });

  it("runs an action once and closes", async () => {
    const onSelect = vi.fn();
    render(<Menu label="Developers"><MenuItem onSelect={onSelect}>Sign out</MenuItem></Menu>);
    await userEvent.click(button());
    await userEvent.click(item("Sign out"));
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(screen.queryByRole("menu")).toBeNull();
  });

  it("keeps its name when the button shows a picture", () => {
    // A single letter as button text tells a screen reader nothing.
    render(<Menu label="Developers" trigger={<span>D</span>} items={items} />);
    expect(button()).toHaveTextContent("D");
  });
});
