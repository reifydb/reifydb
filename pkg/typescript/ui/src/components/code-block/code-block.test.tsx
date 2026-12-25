// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { CodeBlock } from "./code-block.js";

describe("CodeBlock", () => {
  it("renders code content", () => {
    const { container } = render(<CodeBlock code="const x = 1;" language="javascript" />);
    const codeEl = container.querySelector("code");
    expect(codeEl?.textContent).toContain("const x = 1;");
  });

  it("renders copy button by default", () => {
    render(<CodeBlock code="test" />);
    expect(screen.getByRole("button")).toBeInTheDocument();
  });

  it("hides copy button when showCopy is false", () => {
    render(<CodeBlock code="test" showCopy={false} />);
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("applies language class to code element", () => {
    const { container } = render(<CodeBlock code="test" language="json" />);
    const codeEl = container.querySelector("code");
    expect(codeEl?.className).toContain("language-json");
  });

  it("applies custom className", () => {
    const { container } = render(<CodeBlock code="test" className="rounded-lg" />);
    expect(container.firstElementChild?.className).toContain("rounded-lg");
  });

  it("follows the page and has an edge of its own", () => {
    // By day the box is nearly as light as the page, so without a border its edge disappears.
    const { container } = render(<CodeBlock code="test" />);
    const box = container.firstElementChild as HTMLElement;
    expect(box.closest(".data-panel")).toBeNull();
    expect([...box.classList]).toEqual(expect.arrayContaining(["bg-syntax-bg", "border", "border-border-default"]));
    expect(container.querySelector("pre")?.className).toContain("!bg-syntax-bg");
  });

  it("names its copy button", () => {
    // Code boxes are everywhere in the docs, so one silent button there is hundreds of silent buttons.
    render(<CodeBlock code="from users" />);
    expect(screen.getByRole("button", { name: "Copy code" })).toBeInTheDocument();
  });
});
