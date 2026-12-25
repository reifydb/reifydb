// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useEffect, useId, useLayoutEffect, useRef, useState, type MouseEvent, type ReactNode } from "react";
import { Brand } from "../brand/index.js";
import type { NavEntry } from "../link/index.js";
import { AppLink, isCurrent, usePath } from "../link/link.js";
import { Menu } from "../menu/index.js";
import { Sidebar } from "../sidebar/index.js";
import { ThemeSwitch } from "../theme-switch/index.js";

export interface TopBarProps {
  size: "site" | "app";
  brand: { name: string; href: string };
  links?: NavEntry[];
  right?: ReactNode;
  account?: ReactNode;
  pages?: NavEntry[];
  children?: ReactNode;
}

const inPanel = "static! block! h-auto! w-full! overflow-visible! border-r-0! border-b";

const holdsCurrent = (path: string | undefined, entry: NavEntry): boolean =>
  "items" in entry ? entry.items.some((item) => holdsCurrent(path, item)) : isCurrent(path, entry, "start");

const forPanel = (path: string | undefined, entry: NavEntry): NavEntry =>
  "items" in entry
    ? { ...entry, open: true, items: entry.items.map((item) => forPanel(path, item)) }
    : { ...entry, current: isCurrent(path, entry, "start") };

export function TopBar({ size, brand, links = [], right, account, pages = [], children }: TopBarProps): ReactNode {
  const site = size === "site";
  const path = usePath();
  const id = useId();
  const header = useRef<HTMLElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const [open, setOpen] = useState(false);
  const [seen, setSeen] = useState(path);
  if (seen !== path) {
    setSeen(path);
    setOpen(false);
  }

  useLayoutEffect(() => {
    const root = document.documentElement;
    const measure = () => root.style.setProperty("--topbar-h", `${header.current?.offsetHeight ?? 0}px`);
    measure();
    const observer = typeof ResizeObserver === "undefined" ? undefined : new ResizeObserver(measure);
    observer?.observe(header.current!, { box: "border-box" });
    return () => {
      observer?.disconnect();
      root.style.removeProperty("--topbar-h");
    };
  }, []);

  useEffect(() => {
    if (!open) return;
    const escape = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      setOpen(false);
      button.current?.focus();
    };
    document.addEventListener("keydown", escape);
    return () => document.removeEventListener("keydown", escape);
  }, [open]);

  const closeAfterLink = (event: MouseEvent) => {
    if ((event.target as Element).closest("a")) setOpen(false);
  };

  const look = (current: boolean) =>
    `flex h-full! items-center rounded-none! border-y-2 border-t-transparent px-3 font-mono focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-action ${site ? "text-sm!" : "text-xs!"} ${
      current ? "border-b-action font-semibold text-text-primary!" : "border-b-transparent text-text-muted! hover:text-text-primary!"
    }`;

  return (
    <header ref={header} className="sticky top-0 z-40 w-full *:border-b-0 border-b border-border-default bg-bg-secondary">
      <div className={`flex items-center gap-6 px-4 ${site ? "h-[64px]" : "h-[48px]"}`}>
        <AppLink href={brand.href} className="flex shrink-0"><Brand name={brand.name} className={site ? "" : "text-sm"} /></AppLink>
        <nav aria-label="Main" className="hidden h-full lg:flex">
          {links.map((entry) => {
            const current = holdsCurrent(path, entry);
            if ("items" in entry) return <Menu key={entry.label} label={entry.label} items={entry.items} className={look(current)} />;
            if (entry.href === undefined) return <span key={entry.label} className={look(false)}>{entry.label}</span>;
            return <AppLink key={entry.label} href={entry.href} aria-current={current ? "page" : undefined} className={look(current)}>{entry.label}</AppLink>;
          })}
        </nav>
        <div className="ml-auto flex items-center gap-3">
          <div className="hidden items-center gap-3 lg:flex">
            {right}
            <ThemeSwitch />
          </div>
          {account}
          <button
            ref={button}
            type="button"
            aria-label="Menu"
            aria-expanded={open}
            aria-controls={open ? id : undefined}
            onClick={() => setOpen(!open)}
            className="flex size-11 items-center justify-center rounded-sm text-text-primary focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-action lg:hidden"
          >
            <svg aria-hidden="true" width="18" height="18" viewBox="0 0 18 18" stroke="currentColor" strokeWidth="1.5">
              <path d={open ? "M4 4l10 10M14 4L4 14" : "M2 5h14M2 9h14M2 13h14"} />
            </svg>
          </button>
        </div>
      </div>
      {children}
      {open && (
        <div
          id={id}
          role="region"
          aria-label="Menu"
          onClick={closeAfterLink}
          className="absolute inset-x-0 top-full h-[calc(100dvh-var(--topbar-h,0px))] overflow-y-auto overscroll-contain border-t border-border-default bg-bg-secondary lg:hidden"
        >
          {pages.length > 0 && <Sidebar label="Pages" items={pages} className={inPanel} />}
          {links.length > 0 && <Sidebar label="Main" items={links.map((entry) => forPanel(path, entry))} className={inPanel} />}
          <div className="flex flex-wrap items-center gap-3 p-4">
            {right}
            <ThemeSwitch />
          </div>
        </div>
      )}
    </header>
  );
}
