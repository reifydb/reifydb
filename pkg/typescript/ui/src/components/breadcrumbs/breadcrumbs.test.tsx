// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Breadcrumbs } from "./breadcrumbs.js";

describe("Breadcrumbs", () => {
  it("links the way back, and never the page itself", () => {
    // A link to the open page looks like a way out and does nothing.
    render(<Breadcrumbs items={[{ label: "Builder", href: "/builder" }, { label: "Keys", href: "/builder/keys" }]} />);
    const nav = within(screen.getByRole("navigation", { name: "Breadcrumbs" }));
    expect(nav.getAllByRole("link")).toHaveLength(1);
    expect(nav.getByRole("link", { name: "Builder" })).toHaveAttribute("href", "/builder");
    expect(nav.getByText("Keys")).toHaveAttribute("aria-current", "page");
  });

  it("does not read the dividers aloud", () => {
    render(<Breadcrumbs items={[{ label: "Builder", href: "/builder" }, { label: "Keys" }]} />);
    expect(screen.getAllByRole("listitem")).toHaveLength(2);
    expect(screen.getByText("/")).toHaveAttribute("aria-hidden", "true");
  });
});
