// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { SectionHeader } from "./section-header.js";

describe("SectionHeader", () => {
  it("shows no empty line for a missing text, tag or badge", () => {
    // An empty element would still take up space above the page.
    render(<SectionHeader size="app" title="Monitors" />);
    const header = screen.getByRole("heading", { level: 1, name: "Monitors" }).closest("header")!;
    expect([...header.querySelectorAll("*")].filter((el) => el.textContent === "")).toEqual([]);
  });

  it("keeps the tag out of the page name", () => {
    // Read as one, the page would be called "Billing Coming soon" and jump around as its state changes.
    render(<SectionHeader size="app" title="Billing" tag={<span>Coming soon</span>} />);
    expect(screen.getByRole("heading", { level: 1 })).toHaveAccessibleName("Billing");
    expect(screen.getByText("Coming soon")).toBeInTheDocument();
  });

  it("applies custom className", () => {
    const { container } = render(<SectionHeader size="app" title="Section" className="rounded-none" />);
    expect(container.firstElementChild?.className).toContain("rounded-none");
  });

  it.each([["page", 1], ["section", 2], ["app", 1]] as const)("size %s is a heading of level %i", (size, level) => {
    // Screen readers and search engines read the outline; a plain text title is invisible to both.
    render(<SectionHeader size={size} title="Pricing" {...(size === "app" ? { tag: "plans" } : { eyebrow: "plans" })} text="Pay for what you use." badge={<button>Compare</button>} />);
    expect(screen.getByRole("heading", { level, name: "Pricing" })).toBeInTheDocument();
    for (const text of ["plans", "Pay for what you use.", "Compare"]) expect(screen.getByText(text)).toBeInTheDocument();
  });
});
