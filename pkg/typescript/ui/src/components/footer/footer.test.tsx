// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Footer } from "./footer.js";

const brand = { name: "reifydb", href: "/" };

describe("Footer", () => {
  it("groups its links under their title", () => {
    render(<Footer brand={brand} columns={[{ title: "Product", items: [{ label: "Blog", href: "/blog" }] }, { title: "Community", items: [{ label: "GitHub", href: "https://github.com" }] }]} />);
    const community = within(screen.getByRole("list", { name: "Community" }));
    expect(community.getByRole("link", { name: "GitHub" })).toHaveAttribute("target", "_blank");
    expect(community.queryByRole("link", { name: "Blog" })).toBeNull();
  });

  it("names the picture links", () => {
    // A picture has no text, so without a name the link is announced as an address.
    render(<Footer brand={brand} social={[{ label: "Discord", href: "https://discord.gg/x", icon: <svg /> }]} />);
    expect(screen.getByRole("link", { name: "Discord" })).toBeInTheDocument();
  });

  it("draws no empty lists or bars when it only has a name", () => {
    render(<Footer brand={brand} text="Powered by ReifyDB" bottom={[]} columns={[]} />);
    expect(screen.queryByRole("list")).toBeNull();
    expect(within(screen.getByRole("contentinfo")).getAllByRole("link")).toHaveLength(1);
  });
});
