// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, it, expect, vi } from "vitest";
import { Button } from "./button.js";

describe("Button", () => {
  it("renders children", () => {
    render(<Button>Click me</Button>);
    expect(screen.getByRole("button")).toHaveTextContent("Click me");
  });

  it("calls onClick when clicked", async () => {
    const onClick = vi.fn();
    render(<Button onClick={onClick}>Click</Button>);
    await userEvent.click(screen.getByRole("button"));
    expect(onClick).toHaveBeenCalledOnce();
  });

  it("does not call onClick when disabled", async () => {
    const onClick = vi.fn();
    render(
      <Button onClick={onClick} disabled>
        Click
      </Button>,
    );
    await userEvent.click(screen.getByRole("button"));
    expect(onClick).not.toHaveBeenCalled();
  });

  it("applies variant class", () => {
    render(<Button variant="danger">Danger</Button>);
    expect(screen.getByRole("button").className).toContain("text-status-error");
  });

  it("applies custom className", () => {
    render(<Button className="custom-class">Test</Button>);
    expect(screen.getByRole("button").className).toContain("custom-class");
  });

  it("asChild gives a link the look of the button and stays a link", () => {
    // A button around a link is invalid html and is read out twice.
    render(<><Button variant="secondary" size="lg">b</Button><Button asChild variant="secondary" size="lg"><a href="/docs">Docs</a></Button></>);
    const link = screen.getByRole("link", { name: "Docs" });
    expect(screen.getAllByRole("button")).toHaveLength(1);
    expect(link).toHaveAttribute("href", "/docs");
    expect(new Set(link.classList)).toEqual(new Set(screen.getByRole("button").classList));
  });

  it("asChild keeps the classes, handler and ref of the link", async () => {
    // Handlers and refs live on the link, so replacing them would silently break the menu.
    const onClick = vi.fn((e) => e.preventDefault());
    const ref = vi.fn();
    render(<Button asChild className="from-button"><a href="/docs" className="w-full" onClick={onClick} ref={ref}>Docs</a></Button>);
    const link = screen.getByRole("link");
    expect(link).toHaveClass("w-full", "from-button");
    await userEvent.click(link);
    expect(onClick).toHaveBeenCalledOnce();
    expect(ref).toHaveBeenCalledWith(link);
  });
});
