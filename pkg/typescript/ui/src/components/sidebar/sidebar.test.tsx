// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it } from "vitest";
import { LinkProvider, type AppLinkProps, type NavEntry } from "../link/index.js";
import { Sidebar } from "./sidebar.js";

const items: NavEntry[] = [
  { label: "Overview", href: "/docs" },
  { label: "RQL", items: [{ label: "filter", href: "/docs/filter" }, { label: "Windows", items: [{ label: "tumbling", href: "/docs/tumbling" }] }] },
  { label: "Operate", items: [{ label: "Backup", href: "/docs/backup" }] },
  { label: "Always", open: true, items: [{ label: "License", href: "/docs/license" }] },
];
const Link = (props: AppLinkProps) => <a {...props} />;
const app = (path: string) => <LinkProvider link={Link} path={path}><Sidebar label="Docs" items={items} /></LinkProvider>;
const link = (name: string) => screen.queryByRole("link", { name });
const group = (name: string) => screen.getByRole("button", { name });

describe("Sidebar", () => {
  it("marks only the exact page", () => {
    // Every docs page starts with "/docs"; a prefix check would mark the overview on all of them.
    render(app("/docs/filter"));
    expect(screen.getAllByRole("link", { current: "page" })).toEqual([link("filter")]);
  });

  it("opens every group above the current page, and only those", () => {
    // Otherwise the current page is hidden and the reader does not know where they are.
    render(app("/docs/tumbling"));
    expect(link("tumbling")).toBeInTheDocument();
    expect(group("RQL")).toHaveAttribute("aria-expanded", "true");
    expect(group("Operate")).toHaveAttribute("aria-expanded", "false");
    expect(link("Backup")).toBeNull();
  });

  it("starts open where the list says so", () => {
    render(app("/docs"));
    expect(link("License")).toBeInTheDocument();
  });

  it("folds and unfolds by click, also the group of the current page", async () => {
    render(app("/docs/filter"));
    await userEvent.click(group("RQL"));
    expect(link("filter")).toBeNull();
    await userEvent.click(group("RQL"));
    expect(link("filter")).toBeInTheDocument();
  });

  it("opens the group of a new page and keeps what the reader opened", async () => {
    // Folding the reader's groups on every page change makes them search again.
    const { rerender } = render(app("/docs/filter"));
    await userEvent.click(group("Operate"));
    rerender(app("/docs/tumbling"));
    expect(link("tumbling")).toBeInTheDocument();
    expect(link("Backup")).toBeInTheDocument();
  });

  it("shows the short text without making it part of the name", () => {
    // Read as part of the name, every link becomes a whole sentence in a list of links.
    render(<Sidebar label="Examples" items={[{ label: "Candle", href: "/a", description: "Trades in, candles out." }]} />);
    expect(link("Candle")).toHaveAccessibleDescription("Trades in, candles out.");
  });
});
