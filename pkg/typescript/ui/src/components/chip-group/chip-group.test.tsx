// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, it, expect, vi } from "vitest";
import { ChipGroup } from "./chip-group.js";

const options = [
  { value: "a", label: "Alpha" },
  { value: "b", label: "Beta" },
  { value: "c", label: "Gamma" },
];

describe("ChipGroup", () => {
  it("renders all options", () => {
    render(<ChipGroup options={options} value="a" onChange={() => {}} />);
    expect(screen.getAllByRole("button")).toHaveLength(3);
    expect(screen.getByText("Alpha")).toBeInTheDocument();
    expect(screen.getByText("Beta")).toBeInTheDocument();
    expect(screen.getByText("Gamma")).toBeInTheDocument();
  });

  it("highlights the active option", () => {
    render(<ChipGroup options={options} value="b" onChange={() => {}} />);
    expect(screen.getByText("Beta").className).toContain("text-primary ");
    expect(screen.getByText("Alpha").className).toContain("text-text-secondary");
  });

  it("calls onChange with the clicked option value", async () => {
    const onChange = vi.fn();
    render(<ChipGroup options={options} value="a" onChange={onChange} />);
    await userEvent.click(screen.getByText("Gamma"));
    expect(onChange).toHaveBeenCalledWith("c");
  });

  it("applies custom className", () => {
    const { container } = render(
      <ChipGroup options={options} value="a" onChange={() => {}} className="gap-4" />,
    );
    expect(container.firstElementChild?.className).toContain("gap-4");
  });

  it("tells a screen reader which options are active", () => {
    // Colour alone must not carry the state, for one choice as well as for several.
    const pressed = () => screen.getAllByRole("button").map((b) => b.getAttribute("aria-pressed"));
    const { rerender } = render(<ChipGroup options={options} value="b" onChange={() => {}} />);
    expect(pressed()).toEqual(["false", "true", "false"]);
    rerender(<ChipGroup multiple options={options} value={["a", "c"]} onChange={() => {}} />);
    expect(pressed()).toEqual(["true", "false", "true"]);
  });

  it("with several choices, a click adds one or takes it away again", async () => {
    // A click must never drop the other choices, otherwise a monitor loses its regions.
    const onChange = vi.fn();
    render(<ChipGroup multiple options={options} value={["a", "b"]} onChange={onChange} />);
    await userEvent.click(screen.getByText("Gamma"));
    expect(onChange).toHaveBeenLastCalledWith(["a", "b", "c"]);
    await userEvent.click(screen.getByText("Alpha"));
    expect(onChange).toHaveBeenLastCalledWith(["b"]);
  });

  it("does not submit a form around it", async () => {
    // A button without a type submits, so picking a region would save a half-filled monitor.
    const onSubmit = vi.fn((e) => e.preventDefault());
    render(<form onSubmit={onSubmit}><ChipGroup options={options} value="a" onChange={() => {}} /></form>);
    await userEvent.click(screen.getByText("Beta"));
    expect(onSubmit).not.toHaveBeenCalled();
  });

  it("a disabled option cannot be picked", async () => {
    // Only one of the options may be off; the others must still work.
    const onChange = vi.fn();
    render(<ChipGroup options={[options[0], { ...options[1], disabled: true }]} value="b" onChange={onChange} />);
    await userEvent.click(screen.getByText("Beta"));
    expect(onChange).not.toHaveBeenCalled();
    await userEvent.click(screen.getByText("Alpha"));
    expect(onChange).toHaveBeenCalledWith("a");
  });

  it("is large enough for a finger on a touch screen", () => {
    // Below 44px a tap lands on the neighbour, and a short label such as 1m is narrower than that.
    render(<ChipGroup options={[{ value: "1m", label: "1m" }]} value="1m" onChange={() => {}} />);
    expect(screen.getByRole("button").className.split(/\s+/)).toEqual(expect.arrayContaining(["min-h-11", "min-w-11"]));
  });
});
