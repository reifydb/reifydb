// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { Card, CardHeader, CardTitle, CardDescription } from "./card.js";

describe("Card", () => {
  it("renders children", () => {
    render(<Card>Content</Card>);
    expect(screen.getByText("Content")).toBeInTheDocument();
  });

  it("applies custom className", () => {
    const { container } = render(<Card className="custom">Content</Card>);
    expect(container.firstElementChild?.className).toContain("custom");
  });

  it.each([undefined, "none", "sm", "md"] as const)("pad %s sets the space inside exactly once", (pad) => {
    // Two space classes on one box fight, and the larger one wins whatever the page asked for.
    const { container } = render(<Card pad={pad}>Content</Card>);
    const spaces = container.firstElementChild!.className.split(" ").filter((name) => /^p[xytrbl]?-/.test(name));
    expect(spaces.length).toBeLessThanOrEqual(1);
  });
});

describe("CardHeader", () => {
  it("renders children", () => {
    render(<CardHeader>Header</CardHeader>);
    expect(screen.getByText("Header")).toBeInTheDocument();
  });
});

describe("CardTitle", () => {
  it("renders as h3", () => {
    render(<CardTitle>Title</CardTitle>);
    expect(screen.getByRole("heading", { level: 3 })).toHaveTextContent("Title");
  });
});

describe("CardDescription", () => {
  it("renders description text", () => {
    render(<CardDescription>Description</CardDescription>);
    expect(screen.getByText("Description")).toBeInTheDocument();
  });
});

describe("CardHeader with something on the right", () => {
  it("keeps the title and the button in one header", () => {
    // Apps built their own header only because this one had no place for a button.
    render(<CardHeader right={<button>Edit</button>}><CardTitle>Keys</CardTitle></CardHeader>);
    const header = screen.getByRole("button", { name: "Edit" }).parentElement!;
    expect(header).toContainElement(screen.getByRole("heading", { name: "Keys" }));
  });
});

describe("CardHeader looks", () => {
  it.each([undefined, "right"])("line and inset set their own space, with %s on the right", (right) => {
    // A box without space inside must get it from the header, otherwise the title touches the edge.
    const classes = (look?: "plain" | "line" | "inset") =>
      render(<CardHeader look={look} right={right}>Title</CardHeader>).container.firstElementChild!.className.split(/\s+/);
    expect(classes()).toContain("mb-4");
    expect(classes()).not.toContain("px-6");
    expect(classes("line")).toEqual(expect.arrayContaining(["border-b", "px-6"]));
    expect(classes("inset")).toContain("px-6");
    expect(classes("inset")).not.toContain("border-b");
    expect([...classes("line"), ...classes("inset")]).not.toContain("mb-4");
  });

  it("the title has one size", () => {
    // Pages that set their own size on the title are how five looks came to be.
    render(<CardTitle>Keys</CardTitle>);
    expect(screen.getByRole("heading").className.split(/\s+/)).toContain("text-base");
  });
});
