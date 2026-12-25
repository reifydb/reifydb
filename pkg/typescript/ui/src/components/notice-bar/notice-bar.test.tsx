// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { NoticeBar } from "./notice-bar.js";

describe("NoticeBar", () => {
  it("is announced with its title, text and button together", () => {
    // Without a role a screen reader never learns that the session is only temporary.
    render(<NoticeBar title="Guest mode" action={<button>Register</button>}>Temporary key.</NoticeBar>);
    const bar = within(screen.getByRole("status"));
    expect(bar.getByText("Guest mode")).toBeInTheDocument();
    expect(bar.getByText("Temporary key.")).toBeInTheDocument();
    expect(bar.getByRole("button", { name: "Register" })).toBeInTheDocument();
  });

  it("needs nothing but a title", () => {
    render(<NoticeBar title="Welcome back" />);
    expect(screen.getByRole("status").textContent).toBe("Welcome back");
  });
});
