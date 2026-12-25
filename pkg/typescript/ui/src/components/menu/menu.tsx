// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { createContext, useContext, useEffect, useId, useRef, useState, type KeyboardEvent, type ReactNode } from "react";
import type { NavEntry } from "../link/index.js";
import { AppLink, isCurrent, usePath } from "../link/link.js";

export interface MenuProps {
  label: string;
  trigger?: ReactNode;
  items?: NavEntry[];
  children?: ReactNode;
  align?: "left" | "right";
  className?: string;
}

export interface MenuItemProps {
  children: ReactNode;
  icon?: ReactNode;
  href?: string;
  onSelect?: () => void;
}

const CloseContext = createContext<() => void>(() => {});

const row = "flex w-full items-center gap-2 px-3 py-1.5 min-h-11 pointer-fine:min-h-8 text-left font-mono text-xs";
const choice = `${row} text-text-secondary hover:bg-bg-tertiary hover:text-text-primary focus:bg-bg-tertiary focus:text-text-primary focus:outline-none aria-[current=page]:font-semibold aria-[current=page]:text-text-primary`;

function Entries({ items }: { items: NavEntry[] }) {
  const path = usePath();
  const close = useContext(CloseContext);
  const id = useId();
  return items.map((entry, i) => {
    if ("items" in entry) {
      return (
        <div key={entry.label} role="group" aria-labelledby={`${id}-${i}`} className="not-first:mt-1 not-first:border-t not-first:border-border-default not-first:pt-1">
          <span id={`${id}-${i}`} className="block px-3 py-1.5 font-mono text-xs font-semibold text-text-primary">{entry.label}</span>
          <Entries items={entry.items} />
        </div>
      );
    }
    const text = entry.description && <span className="ml-auto pl-4 font-normal text-text-muted">{entry.description}</span>;
    if (entry.href === undefined) return <span key={entry.label} className={`${row} text-text-muted`}>{entry.label}{text}</span>;
    return (
      <AppLink key={entry.label} href={entry.href} role="menuitem" tabIndex={-1} onClick={close} aria-current={isCurrent(path, entry, "start") ? "page" : undefined} className={choice}>
        {entry.label}
        {text}
      </AppLink>
    );
  });
}

export function Menu({ label, trigger, items = [], children, align = "left", className = "" }: MenuProps): ReactNode {
  const [open, setOpen] = useState(false);
  const root = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  const choices = () => [...root.current!.querySelectorAll<HTMLElement>('[role="menuitem"]')];

  useEffect(() => {
    if (!open) return;
    choices()[0]?.focus();
    const outside = (event: MouseEvent) => {
      if (!root.current?.contains(event.target as Node)) setOpen(false);
    };
    document.addEventListener("mousedown", outside);
    return () => document.removeEventListener("mousedown", outside);
  }, [open]);

  const close = () => {
    button.current?.focus();
    setOpen(false);
  };

  const onKeyDown = (event: KeyboardEvent) => {
    if (!open) {
      if (event.key !== "ArrowDown") return;
      event.preventDefault();
      setOpen(true);
      return;
    }
    const all = choices();
    const at = all.indexOf(document.activeElement as HTMLElement);
    const moves: Record<string, () => void> = {
      ArrowDown: () => all[(at + 1) % all.length]?.focus(),
      ArrowUp: () => all[at <= 0 ? all.length - 1 : at - 1]?.focus(),
      Home: () => all[0]?.focus(),
      End: () => all[all.length - 1]?.focus(),
      Escape: close,
    };
    if (event.key === "Tab") close();
    if (event.key === " " && at >= 0) moves[" "] = () => all[at].click();
    if (!moves[event.key]) return;
    event.preventDefault();
    event.stopPropagation();
    moves[event.key]();
  };

  return (
    <div ref={root} className="relative inline-flex" onKeyDown={onKeyDown}>
      <button
        ref={button}
        type="button"
        aria-label={trigger ? label : undefined}
        aria-haspopup="menu"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
        className={`inline-flex h-11 items-center gap-1.5 rounded-sm font-mono text-xs text-text-secondary hover:text-text-primary focus-visible:outline-2 focus-visible:outline-action pointer-fine:h-8 ${className}`}
      >
        {trigger ?? <>{label}<span aria-hidden="true" className="text-text-muted">{"\u25be"}</span></>}
      </button>
      {open && (
        <CloseContext.Provider value={close}>
          <div
            role="menu"
            aria-label={label}
            className={`absolute top-full z-50 mt-1 max-h-[70vh] w-max min-w-48 max-w-[calc(100vw-2rem)] overflow-y-auto rounded-md border border-border-default bg-bg-secondary py-1 shadow-[var(--shadow-medium)] ${align === "right" ? "right-0" : "left-0"}`}
          >
            <Entries items={items} />
            {children}
          </div>
        </CloseContext.Provider>
      )}
    </div>
  );
}

export function MenuItem({ children, icon, href, onSelect }: MenuItemProps): ReactNode {
  const close = useContext(CloseContext);
  const select = () => {
    close();
    onSelect?.();
  };
  if (href !== undefined) return <AppLink href={href} role="menuitem" tabIndex={-1} onClick={select} className={choice}>{icon}{children}</AppLink>;
  return <button type="button" role="menuitem" tabIndex={-1} onClick={select} className={choice}>{icon}{children}</button>;
}
