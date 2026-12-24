// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { fireEvent, render, screen } from "@testing-library/react";
import { describe, it, expect } from "vitest";
import { FaqItem } from "./faq-item.js";

const ANSWER = "Yes, every view updates in the same transaction.";

describe("FaqItem", () => {
  it("starts closed", () => {
    render(<FaqItem question="Is it transactional?" answer={ANSWER} />);
    expect(screen.getByRole("button", { name: "Is it transactional?" })).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText(ANSWER)).toBeNull();
  });

  it("opens on click and closes on a second click", () => {
    render(<FaqItem question="Is it transactional?" answer={ANSWER} />);
    const button = screen.getByRole("button");
    fireEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "true");
    fireEvent.click(button);
    expect(button).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText(ANSWER)).toBeNull();
  });

  it("shows the full answer as soon as it opens", () => {
    // The answer must never arrive in pieces, otherwise a reader waits for text that is already there.
    render(<FaqItem question="Q" answer={ANSWER} />);
    fireEvent.click(screen.getByRole("button"));
    expect(screen.getByText(ANSWER)).toBeVisible();
    expect(screen.getByText(ANSWER).textContent).toBe(ANSWER);
  });

  it("rotates the arrow only while open", () => {
    const { container } = render(<FaqItem question="Q" answer={ANSWER} />);
    const arrow = container.querySelector("svg")!;
    expect(arrow).not.toHaveClass("rotate-90");
    fireEvent.click(screen.getByRole("button"));
    expect(arrow).toHaveClass("rotate-90", "text-text-primary");
  });
});
