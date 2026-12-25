// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { LinkProvider, type AppLinkProps } from "../link/index.js";
import { TopBar, type TopBarProps } from "./top-bar.js";

const Link = ({ href, onClick, ...rest }: AppLinkProps) => <a href={href} onClick={(event) => { event.preventDefault(); onClick?.(); }} {...rest} />;
const props: TopBarProps = {
  size: "app",
  brand: { name: "reifydb uptime", href: "/monitors" },
  links: [{ label: "Monitors", href: "/monitors" }, { label: "More", items: [{ label: "Probes", href: "/probes" }] }],
};
const app = (path: string, extra: Partial<TopBarProps> = {}) => <LinkProvider link={Link} path={path}><TopBar {...props} {...extra} /></LinkProvider>;
const menu = () => screen.getByRole("button", { name: "Menu" });
const panel = () => within(screen.getByRole("region", { name: "Menu" }));

beforeEach(() => {
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }));
});

describe("TopBar", () => {
  it("the name leads home", () => {
    render(app("/probes"));
    expect(within(screen.getByRole("banner")).getByRole("link", { name: "reifydb uptime" })).toHaveAttribute("href", "/monitors");
  });

  it("shows a name without a link where there is no home to go to", () => {
    // Visitors of a public status page have no account, so a link would lead them to a login.
    render(app("/monitors", { brand: { name: "reifydb uptime" }, links: [] }));
    expect(screen.getByText("reifydb uptime")).toBeInTheDocument();
    expect(screen.queryByRole("link")).toBeNull();
  });

  it("marks exactly one link as the current page, also on the pages below it", () => {
    render(app("/monitors/42"));
    const nav = screen.getByRole("navigation", { name: "Main" });
    expect(within(nav).getAllByRole("link", { current: "page" })).toHaveLength(1);
    expect(within(nav).getByRole("link", { current: "page" })).toHaveTextContent("Monitors");
  });

  it("holds the theme switch without being asked", () => {
    // Every app needs it; as an option one app would forget it again.
    render(app("/monitors"));
    expect(screen.getByRole("button", { name: /^Switch to/ })).toBeInTheDocument();
  });

  it("puts every link of the bar into the phone menu", async () => {
    // A link missing here can never be reached on a phone.
    render(app("/monitors", { pages: [{ label: "Intro", href: "/docs/intro" }] }));
    expect(menu()).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByRole("region", { name: "Menu" })).toBeNull();
    await userEvent.click(menu());
    expect(menu()).toHaveAttribute("aria-expanded", "true");
    for (const name of ["Monitors", "Probes", "Intro"]) expect(panel().getByRole("link", { name })).toBeInTheDocument();
  });

  it("closes the phone menu after a choice, also for the page that is already open", async () => {
    // The path does not change for the open page, so waiting for a new path would leave the menu up.
    render(app("/monitors"));
    await userEvent.click(menu());
    await userEvent.click(panel().getByRole("link", { name: "Monitors" }));
    expect(screen.queryByRole("region", { name: "Menu" })).toBeNull();
  });

  it("closes the phone menu when the page changes in another way", async () => {
    // The back button changes the page without a click in the menu.
    const { rerender } = render(app("/monitors"));
    await userEvent.click(menu());
    rerender(app("/probes"));
    expect(screen.queryByRole("region", { name: "Menu" })).toBeNull();
  });

  it("Escape closes the phone menu and gives the focus back", async () => {
    render(app("/monitors"));
    await userEvent.click(menu());
    await userEvent.keyboard("{Escape}");
    expect(screen.queryByRole("region", { name: "Menu" })).toBeNull();
    expect(menu()).toHaveFocus();
  });

  it("keeps notices inside the sticky header", () => {
    // Outside of it a notice scrolls away, and the bar covers it.
    render(app("/monitors", { children: <p>stream lost</p> }));
    expect(within(screen.getByRole("banner")).getByText("stream lost")).toBeInTheDocument();
  });
});
