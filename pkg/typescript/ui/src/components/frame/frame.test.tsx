// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { Frame } from "./frame.js";

describe("Frame", () => {
  it("draws the frame box around its children", () => {
    // Lines carry the page structure; a frame without its class draws no box.
    const { container } = render(<Frame><p>content</p></Frame>);
    expect(container.firstElementChild).toHaveClass("frame");
    expect(container.firstElementChild?.contains(screen.getByText("content"))).toBe(true);
  });

  it("renders the legend as the first child so it sits on the top line", () => {
    const { container } = render(<Frame legend="Only changes"><p>content</p></Frame>);
    const legend = screen.getByText("Only changes");
    expect(legend).toHaveClass("frame__legend");
    expect(container.firstElementChild?.firstElementChild).toBe(legend);
  });

  it("renders no legend element when none is given", () => {
    // An empty legend would still cut a gap into the top line.
    const { container } = render(<Frame><p>content</p></Frame>);
    expect(container.querySelector(".frame__legend")).toBeNull();
  });

  it("plain is the default tone", () => {
    const { container } = render(<Frame>body</Frame>);
    expect(container.firstElementChild).not.toHaveClass("frame--core");
  });

  it("core tone marks the dark box", () => {
    const { container } = render(<Frame tone="core">body</Frame>);
    expect(container.firstElementChild).toHaveClass("frame", "frame--core");
  });

  it("keeps its own classes when a className is added", () => {
    const { container } = render(<Frame className="p-0">body</Frame>);
    expect(container.firstElementChild).toHaveClass("frame", "p-0");
  });
});
