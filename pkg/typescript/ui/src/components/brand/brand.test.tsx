// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { Brand } from "./brand.js";

describe("Brand", () => {
  it("shows the bird and the name as given", () => {
    // The name is lower case in all five apps, so the component must never change its letters.
    const { container } = render(<Brand name="raptor.trade" />);
    expect(screen.getByText("raptor.trade")).toBeInTheDocument();
    expect(container.querySelectorAll(".brand-bird")).toHaveLength(1);
  });

  it("is read out once", () => {
    // The bird repeats the name; without aria-hidden a screen reader says the brand twice.
    const { container } = render(<a href="/"><Brand name="reifydb" /></a>);
    expect(container.querySelector(".brand-bird")).toHaveAttribute("aria-hidden", "true");
    expect(screen.getByRole("link")).toHaveAccessibleName("reifydb");
  });
});
