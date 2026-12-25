// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import { useEffect, useId, useRef, useState, type ReactNode } from "react";
import type { NavEntry } from "../link/index.js";
import { AppLink, isCurrent, usePath } from "../link/link.js";

export interface SidebarProps {
  label: string;
  items: NavEntry[];
  className?: string;
}

const row = "flex w-full border-l-2 px-3 py-1.5 text-left font-mono text-[13px] min-h-11 lg:pointer-fine:min-h-0 focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-action";
const indents = ["pl-3", "pl-7", "pl-11", "pl-15"];
const keyOf = (above: string, entry: NavEntry) => `${above}/${entry.label}`;

function groupsAbove(items: NavEntry[], path: string | undefined, above = ""): string[] | null {
  for (const entry of items) {
    if (!("items" in entry)) {
      if (isCurrent(path, entry, "exact")) return [];
      continue;
    }
    const key = keyOf(above, entry);
    const below = groupsAbove(entry.items, path, key);
    if (below) return [key, ...below];
  }
  return null;
}

interface EntriesProps {
  items: NavEntry[];
  above: string;
  depth: number;
  path: string | undefined;
  folded: Record<string, boolean>;
  fold: (key: string, folded: boolean) => void;
}

function Entries({ items, above, depth, path, folded, fold }: EntriesProps) {
  const id = useId();
  const indent = indents[Math.min(depth, indents.length - 1)];
  return (
    <ul>
      {items.map((entry, i) => {
        const key = keyOf(above, entry);
        if ("items" in entry) {
          const open = !(folded[key] ?? !entry.open);
          return (
            <li key={key} className="mb-1">
              <button type="button" aria-expanded={open} onClick={() => fold(key, open)} className={`${row} ${indent} items-center gap-2 border-transparent font-semibold text-text-primary hover:bg-bg-tertiary`}>
                <span aria-hidden="true" className="w-2 text-text-muted">{open ? "\u25be" : "\u25b8"}</span>
                {entry.label}
              </button>
              {open && <Entries items={entry.items} above={key} depth={depth + 1} path={path} folded={folded} fold={fold} />}
            </li>
          );
        }
        const current = isCurrent(path, entry, "exact");
        const about = entry.description ? `${id}-${i}` : undefined;
        const text = (
          <>
            {entry.label}
            {about && <span id={about} aria-hidden="true" className="mt-0.5 font-body text-xs font-normal text-text-muted">{entry.description}</span>}
          </>
        );
        const look = `${row} ${indent} flex-col justify-center wrap-anywhere ${current ? "border-action bg-bg-tertiary font-semibold text-text-primary" : "border-transparent text-text-muted"}`;
        return (
          <li key={key}>
            {entry.href === undefined ? (
              <span className={look}>{text}</span>
            ) : (
              <AppLink href={entry.href} aria-current={current ? "page" : undefined} aria-describedby={about} className={`${look} hover:bg-bg-tertiary hover:text-text-primary`}>{text}</AppLink>
            )}
          </li>
        );
      })}
    </ul>
  );
}

export function Sidebar({ label, items, className = "" }: SidebarProps): ReactNode {
  const path = usePath();
  const list = useRef<HTMLElement>(null);
  const above = groupsAbove(items, path);
  const place = above ? `${path} ${above.join(" ")}` : undefined;
  const unfolded = () => Object.fromEntries((above ?? []).map((key) => [key, false]));
  const [seen, setSeen] = useState(place);
  const [folded, setFolded] = useState<Record<string, boolean>>(unfolded);
  if (seen !== place) {
    setSeen(place);
    setFolded({ ...folded, ...unfolded() });
  }

  useEffect(() => {
    const box = list.current!;
    const link = box.querySelector('[aria-current="page"]')?.getBoundingClientRect();
    const view = box.getBoundingClientRect();
    if (link && (link.top < view.top || link.bottom > view.bottom)) box.scrollTop += link.top - view.top - view.height / 2;
  }, [place]);

  return (
    <nav
      ref={list}
      aria-label={label}
      className={`sticky top-[var(--topbar-h,0px)] hidden h-[calc(100dvh-var(--topbar-h,0px))] w-[240px] shrink-0 self-start overflow-y-auto border-r border-border-default bg-bg-secondary py-3 lg:block ${className}`}
    >
      <Entries items={items} above="" depth={0} path={path} folded={folded} fold={(key, now) => setFolded({ ...folded, [key]: now })} />
    </nav>
  );
}
