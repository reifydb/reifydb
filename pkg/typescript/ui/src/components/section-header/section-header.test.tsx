// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { SectionHeader } from "./section-header.js";

describe("SectionHeader", () => {
  it("renders title", () => {
    render(<SectionHeader title="My Section" />);
    expect(screen.getByText("My Section")).toBeInTheDocument();
  });

  it("renders badge when provided", () => {
    render(<SectionHeader title="Section" badge={<span>3 active</span>} />);
    expect(screen.getByText("3 active")).toBeInTheDocument();
  });

  it("does not render badge when not provided", () => {
    const { container } = render(<SectionHeader title="Section" />);
    expect(container.firstElementChild?.children).toHaveLength(1);
  });

  it("applies custom className", () => {
    const { container } = render(<SectionHeader title="Section" className="rounded-none" />);
    expect(container.firstElementChild?.className).toContain("rounded-none");
  });

  it.each([["page", 1], ["section", 2]] as const)("size %s is a heading of level %i", (size, level) => {
    // Screen readers and search engines read the outline; a plain text title is invisible to both.
    render(<SectionHeader size={size} title="Pricing" eyebrow="plans" text="Pay for what you use." badge={<button>Compare</button>} />);
    expect(screen.getByRole("heading", { level, name: "Pricing" })).toBeInTheDocument();
    for (const text of ["plans", "Pay for what you use.", "Compare"]) expect(screen.getByText(text)).toBeInTheDocument();
  });
});
