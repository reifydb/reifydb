// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { AppLink, isCurrent, LinkProvider, usePath, type AppLinkProps } from "./link.js";

const RouterLink = ({ href, ...rest }: AppLinkProps) => <a data-router href={href} {...rest} />;

function inApp(child: React.ReactNode) {
  return render(<LinkProvider link={RouterLink} path="/docs/rql">{child}</LinkProvider>);
}

describe("AppLink", () => {
  it("uses the link of the app", () => {
    // Without the app's own link every click reloads the whole page.
    inApp(<AppLink href="/docs">Docs</AppLink>);
    expect(screen.getByRole("link", { name: "Docs" })).toHaveAttribute("data-router");
  });

  it("is a plain link when there is no provider", () => {
    // Canvas has no router, and must still get working links.
    render(<AppLink href="/docs">Docs</AppLink>);
    expect(screen.getByRole("link", { name: "Docs" })).toHaveAttribute("href", "/docs");
  });

  it.each(["https://github.com/reifydb", "http://localhost:8090", "//cdn.reifydb.com"])("opens %s in a new tab", (href) => {
    // A router treats a full address as a page of its own; without noopener the new tab controls ours.
    inApp(<AppLink href={href}>Out</AppLink>);
    const link = screen.getByRole("link", { name: "Out" });
    expect(link).not.toHaveAttribute("data-router");
    expect(link).toHaveAttribute("target", "_blank");
    expect(link.getAttribute("rel")).toContain("noopener");
  });

  it("leaves a mail address to the browser", () => {
    // A new tab for a mail address stays open and empty.
    inApp(<AppLink href="mailto:hi@example.com">Mail</AppLink>);
    const link = screen.getByRole("link", { name: "Mail" });
    expect(link).not.toHaveAttribute("data-router");
    expect(link).not.toHaveAttribute("target");
  });
});

describe("usePath", () => {
  it("gives the path of the provider", () => {
    const Show = () => <p>{usePath()}</p>;
    inApp(<Show />);
    expect(screen.getByText("/docs/rql")).toBeInTheDocument();
  });
});

describe("isCurrent", () => {
  it.each([
    ["/docs/rql", "/docs", "start", true],
    ["/docs", "/docs", "start", true],
    ["/docs/", "/docs", "start", true],
    ["/docs/rql", "/docs", "exact", false],
    ["/docs/", "/docs", "exact", true],
    ["/docs-old", "/docs", "start", false],
    ["/blog", "/", "start", false],
    ["/", "/", "start", true],
    [undefined, "/docs", "start", false],
  ] as const)("at %s the link to %s (%s) is current: %s", (path, href, rule, expected) => {
    // A plain prefix check would mark "/" on every page and "/docs" on "/docs-old".
    expect(isCurrent(path, { label: "x", href }, rule)).toBe(expected);
  });

  it("never marks another site, or an entry without a page", () => {
    expect(isCurrent("/docs", { label: "x", href: "https://a.com/docs" }, "start")).toBe(false);
    expect(isCurrent("/docs", { label: "soon" }, "start")).toBe(false);
  });

  it("lets the entry decide when it says so itself", () => {
    // Examples choose their page behind the question mark, which the path never contains.
    expect(isCurrent("/examples", { label: "x", href: "/examples?id=a", current: true }, "exact")).toBe(true);
    expect(isCurrent("/examples", { label: "x", href: "/examples", current: false }, "exact")).toBe(false);
  });
});
