// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, it, expect, vi } from "vitest";
import { Tabs } from "./tabs.js";

const tabs = [
  { value: "a", label: "Tab A" },
  { value: "b", label: "Tab B" },
  { value: "c", label: "Tab C" },
];

function stubViewport(mobile: boolean) {
  // jsdom has no matchMedia; the stub decides which branch of the width switch renders.
  vi.stubGlobal("matchMedia", (query: string) => ({
    matches: mobile,
    media: query,
    addEventListener: () => {},
    removeEventListener: () => {},
  }));
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("Tabs", () => {
  it("renders a select instead of buttons on a narrow screen", () => {
    // A row of tabs overflows a phone; below 768px the same choices must collapse into one select.
    stubViewport(true);
    render(<Tabs tabs={tabs} value="b" onChange={() => {}} />);
    expect(screen.queryAllByRole("button")).toHaveLength(0);
    expect(screen.getByRole("combobox")).toHaveValue("b");
  });

  it("renders all tabs", () => {
    stubViewport(false);
    render(<Tabs tabs={tabs} value="a" onChange={() => {}} />);
    expect(screen.getAllByRole("button")).toHaveLength(3);
  });

  it("renders tab labels", () => {
    stubViewport(false);
    render(<Tabs tabs={tabs} value="a" onChange={() => {}} />);
    expect(screen.getByText("Tab A")).toBeInTheDocument();
    expect(screen.getByText("Tab B")).toBeInTheDocument();
  });

  it("calls onChange when tab is clicked", async () => {
    stubViewport(false);
    const onChange = vi.fn();
    render(<Tabs tabs={tabs} value="a" onChange={onChange} />);
    await userEvent.click(screen.getByText("Tab B"));
    expect(onChange).toHaveBeenCalledWith("b");
  });

  it("highlights active tab", () => {
    // Only the active tab carries the dark underline; otherwise the user cannot tell which view is shown.
    stubViewport(false);
    render(<Tabs tabs={tabs} value="b" onChange={() => {}} />);
    expect(screen.getByText("Tab B").className).toContain("border-action");
    expect(screen.getByText("Tab A").className).not.toContain("border-action");
    expect(screen.getByText("Tab A").className).toContain("border-transparent");
  });
});
