// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { StatusBar } from "../status-bar/index.js";
import { StatusDot } from "./status-dot.js";

describe("StatusDot", () => {
  it("says its state in words when it has a label", () => {
    // Red and green look the same to some people, so colour alone must never carry the state.
    render(<StatusDot tone="danger" label="down" />);
    expect(screen.getByRole("img", { name: "down" })).toHaveAttribute("title", "down");
  });

  it("stays silent when the text next to it says it already", () => {
    const { container } = render(<StatusDot tone="success" />);
    expect(container.firstElementChild).toHaveAttribute("aria-hidden", "true");
  });

  it("moves only when asked", () => {
    // Movement means trouble; a healthy dot that moves hides the broken one.
    const { container } = render(<><StatusDot tone="danger" /><StatusDot tone="danger" pulse /></>);
    expect(container.querySelectorAll(".animate-pulse")).toHaveLength(1);
  });

  it("is the dot of the status bar too", () => {
    const dot = render(<StatusDot tone="warning" size="sm" />).container.firstElementChild!;
    const bar = render(<StatusBar items={[{ dot: "warning", label: "slow" }]} />);
    expect(bar.container.innerHTML).toContain(dot.outerHTML);
  });
});
