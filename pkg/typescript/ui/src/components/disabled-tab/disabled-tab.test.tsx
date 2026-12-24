// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { DisabledTab, DisabledTabIcon, DisabledTabLabel } from "./disabled-tab.js";

describe("DisabledTab", () => {
  it("renders children", () => {
    render(<DisabledTab>Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveTextContent("Content");
  });

  it("is always disabled", () => {
    render(<DisabledTab>Content</DisabledTab>);
    expect(screen.getByRole("button")).toBeDisabled();
  });

  it("defaults to the coming-soon variant", () => {
    render(<DisabledTab>Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveAttribute("data-variant", "coming-soon");
  });

  it("applies the locked variant", () => {
    render(<DisabledTab variant="locked">Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveAttribute("data-variant", "locked");
  });

  it("applies the disabled variant", () => {
    render(<DisabledTab variant="disabled">Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveAttribute("data-variant", "disabled");
  });

  it("defaults to the md size", () => {
    render(<DisabledTab>Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveAttribute("data-size", "md");
  });

  it("applies the sm size", () => {
    render(<DisabledTab size="sm">Content</DisabledTab>);
    expect(screen.getByRole("button")).toHaveAttribute("data-size", "sm");
  });

  it("applies a custom className", () => {
    render(<DisabledTab className="custom">Content</DisabledTab>);
    expect(screen.getByRole("button").className).toContain("custom");
  });
});

describe("DisabledTabIcon", () => {
  it("renders the default lock icon when no children are provided", () => {
    const { container } = render(<DisabledTabIcon />);
    expect(container.querySelector("svg")).toBeInTheDocument();
  });

  it("renders custom icon children", () => {
    render(
      <DisabledTabIcon>
        <span data-testid="custom-icon">custom</span>
      </DisabledTabIcon>,
    );
    expect(screen.getByTestId("custom-icon")).toBeInTheDocument();
  });
});

describe("DisabledTabLabel", () => {
  it("renders children", () => {
    render(<DisabledTabLabel>Raydium</DisabledTabLabel>);
    expect(screen.getByText("Raydium")).toBeInTheDocument();
  });
});

describe("DisabledTab composition", () => {
  it("composes icon + label inside the tab", () => {
    render(
      <DisabledTab variant="coming-soon" size="md">
        <DisabledTabIcon />
        <DisabledTabLabel>Raydium</DisabledTabLabel>
      </DisabledTab>,
    );
    expect(screen.getByRole("button")).toBeDisabled();
    expect(screen.getByText("Raydium")).toBeInTheDocument();
  });
});
