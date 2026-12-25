// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import {
  DisabledCard,
  DisabledCardBadge,
  DisabledCardDescription,
  DisabledCardHeader,
  DisabledCardIcon,
  DisabledCardTitle,
} from "./disabled-card.js";

describe("DisabledCard", () => {
  it("renders children", () => {
    render(<DisabledCard>Content</DisabledCard>);
    expect(screen.getByText("Content")).toBeInTheDocument();
  });

  it("defaults to the coming-soon variant", () => {
    const { container } = render(<DisabledCard>Content</DisabledCard>);
    expect(container.firstElementChild).toHaveAttribute("data-variant", "coming-soon");
  });

  it("applies the locked variant", () => {
    const { container } = render(<DisabledCard variant="locked">Content</DisabledCard>);
    expect(container.firstElementChild).toHaveAttribute("data-variant", "locked");
  });

  it("applies the disabled variant", () => {
    const { container } = render(<DisabledCard variant="disabled">Content</DisabledCard>);
    expect(container.firstElementChild).toHaveAttribute("data-variant", "disabled");
  });

  it("applies a custom className", () => {
    const { container } = render(<DisabledCard className="custom">Content</DisabledCard>);
    expect(container.firstElementChild?.className).toContain("custom");
  });
});

describe("DisabledCardHeader", () => {
  it("renders children", () => {
    render(<DisabledCardHeader>Header</DisabledCardHeader>);
    expect(screen.getByText("Header")).toBeInTheDocument();
  });
});

describe("DisabledCardIcon", () => {
  it("renders the default lock icon when no children are provided", () => {
    const { container } = render(<DisabledCardIcon />);
    expect(container.querySelector("svg")).toBeInTheDocument();
  });

  it("renders custom icon children", () => {
    render(
      <DisabledCardIcon>
        <span data-testid="custom-icon">custom</span>
      </DisabledCardIcon>,
    );
    expect(screen.getByTestId("custom-icon")).toBeInTheDocument();
  });
});

describe("DisabledCardTitle", () => {
  it("renders children", () => {
    render(<DisabledCardTitle>My Title</DisabledCardTitle>);
    expect(screen.getByText("My Title")).toBeInTheDocument();
  });
});

describe("DisabledCardDescription", () => {
  it("renders children", () => {
    render(<DisabledCardDescription>Description</DisabledCardDescription>);
    expect(screen.getByText("Description")).toBeInTheDocument();
  });
});

describe("DisabledCardBadge", () => {
  it("renders children", () => {
    render(<DisabledCardBadge>Coming Soon</DisabledCardBadge>);
    expect(screen.getByText("Coming Soon")).toBeInTheDocument();
  });
});

describe("DisabledCard composition", () => {
  it("composes all sub-components together", () => {
    render(
      <DisabledCard variant="coming-soon">
        <DisabledCardHeader>
          <DisabledCardIcon />
          <DisabledCardTitle>RSI</DisabledCardTitle>
        </DisabledCardHeader>
        <DisabledCardDescription>Dual EMA momentum oscillator</DisabledCardDescription>
        <DisabledCardBadge>Coming Soon</DisabledCardBadge>
      </DisabledCard>,
    );
    expect(screen.getByText("RSI")).toBeInTheDocument();
    expect(screen.getByText("Dual EMA momentum oscillator")).toBeInTheDocument();
    expect(screen.getByText("Coming Soon")).toBeInTheDocument();
  });
});

describe("DisabledCard space inside", () => {
  it.each([[undefined, ["p-4"]], ["sm", ["p-4"]], ["none", []]] as const)("pad %s sets it at most once", (pad, want) => {
    // Two space classes on one box fight, and the larger one wins whatever the page asked for.
    const { container } = render(<DisabledCard pad={pad}>Content</DisabledCard>);
    expect(container.firstElementChild!.className.split(/\s+/).filter((name) => /^p-\d/.test(name))).toEqual(want);
  });
});
