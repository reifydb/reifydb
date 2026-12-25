// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { Badge } from "./badge.js";

describe("Badge", () => {
  it("renders children", () => {
    render(<Badge>Status</Badge>);
    expect(screen.getByText("Status")).toBeInTheDocument();
  });

  it("applies variant styling", () => {
    render(<Badge variant="danger">Error</Badge>);
    expect(screen.getByText("Error").className).toContain("text-status-error");
  });

  it("applies custom className", () => {
    render(<Badge className="ml-2">Test</Badge>);
    expect(screen.getByText("Test").className).toContain("ml-2");
  });

  it("uses default variant when none specified", () => {
    render(<Badge>Default</Badge>);
    expect(screen.getByText("Default").className).toContain("text-text-primary");
  });

  it("every kind has the same box", () => {
    // Kinds with a look of their own are how a green pill came to stand beside a bare word.
    const kinds = ["active", "inactive", "coming-soon", "default", "signal", "success", "danger", "warning", "error", "outline"] as const;
    const shape = (kind: (typeof kinds)[number]) => {
      const { container, unmount } = render(<Badge variant={kind}>word</Badge>);
      const classes = container.firstElementChild!.className.split(/\s+/).filter((name) => /^(rounded|border$|px-|py-|p-|leading-|font-mono|text-\[)/.test(name));
      unmount();
      return classes.sort().join(" ");
    };
    expect(shape("default")).toContain("border");
    expect(new Set(kinds.map(shape)).size).toBe(1);
  });
});
