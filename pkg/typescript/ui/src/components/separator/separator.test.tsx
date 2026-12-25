// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { Separator } from "./separator.js";

describe("Separator", () => {
  it("renders a div", () => {
    const { container } = render(<Separator />);
    expect(container.firstElementChild).toBeInTheDocument();
  });

  it("applies default styling", () => {
    const { container } = render(<Separator />);
    expect(container.firstElementChild?.className).toContain("bg-border-default");
  });

  it("is a line across the box it sits in", () => {
    // Between stacked sections an upright line looks like a stray dash and separates nothing.
    const { container } = render(<Separator />);
    expect(container.firstElementChild).toHaveClass("h-px", "w-full");
    expect(container.firstElementChild?.className).not.toMatch(/\bw-px\b|\bh-5\b/);
  });

  it("applies custom className", () => {
    const { container } = render(<Separator className="h-8" />);
    expect(container.firstElementChild?.className).toContain("h-8");
  });
});
