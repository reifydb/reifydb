// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, it, expect, vi, beforeEach } from "vitest";
import { CopyButton } from "./copy-button.js";

describe("CopyButton", () => {
  beforeEach(() => {
    Object.assign(navigator, {
      clipboard: { writeText: vi.fn().mockResolvedValue(undefined) },
    });
  });

  it("renders a button", () => {
    render(<CopyButton text="test" />);
    expect(screen.getByRole("button")).toBeInTheDocument();
  });

  it("renders label when provided", () => {
    render(<CopyButton text="test" label="Copy" />);
    expect(screen.getByText("Copy")).toBeInTheDocument();
  });

  it("copies text to clipboard on click", async () => {
    render(<CopyButton text="hello" />);
    await userEvent.click(screen.getByRole("button"));
    expect(navigator.clipboard.writeText).toHaveBeenCalledWith("hello");
  });

  it("shows copied state after click", async () => {
    render(<CopyButton text="test" label="Copy" />);
    await userEvent.click(screen.getByRole("button"));
    expect(screen.getByText("Copied!")).toBeInTheDocument();
  });

  it.each([[undefined, "Copy", "Copied"], ["pool address", "Copy pool address", "Copied pool address"]])(
    "says that it copies %s, and that it has",
    async (what, before, after) => {
      // Without a name a screen reader only says "button", and never that the copy worked.
      render(<CopyButton text="test" what={what} />);
      await userEvent.click(screen.getByRole("button", { name: before }));
      expect(screen.getByRole("button", { name: after })).toBeInTheDocument();
    },
  );

  it("is called what it shows when it has a label", () => {
    // A spoken name that differs from the visible text breaks voice control, which clicks by what is read.
    render(<CopyButton text="test" label="Copy" what="API key" />);
    expect(screen.getByRole("button", { name: "Copy" })).toBeInTheDocument();
  });

  it("calls onCopy callback", async () => {
    const onCopy = vi.fn();
    render(<CopyButton text="test" onCopy={onCopy} />);
    await userEvent.click(screen.getByRole("button"));
    expect(onCopy).toHaveBeenCalledOnce();
  });

  it("leaves no timer behind when it is removed", async () => {
    // A timer that outlives the button must never fire into a page that is already gone.
    vi.useFakeTimers();
    try {
      const { unmount } = render(<CopyButton text="test" />);
      await act(async () => {
        fireEvent.click(screen.getByRole("button"));
      });
      unmount();
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("is large enough for a finger on a touch screen", () => {
    // Below 44px a tap lands on the neighbour, which in a list means the wrong address is copied.
    render(<CopyButton text="test" />);
    expect(screen.getByRole("button").className.split(/\s+/)).toEqual(expect.arrayContaining(["min-h-11", "min-w-11"]));
  });
});
