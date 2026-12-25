// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

import type { ReactNode } from "react";
import type { LinkItem } from "../link/index.js";
import { AppLink } from "../link/link.js";

export interface BreadcrumbsProps {
  items: LinkItem[];
  className?: string;
}

export function Breadcrumbs({ items, className = "" }: BreadcrumbsProps): ReactNode {
  return (
    <nav aria-label="Breadcrumbs" className={className}>
      <ol className="flex flex-wrap items-center gap-1.5 text-sm">
        {items.map((item, i) => {
          const last = i === items.length - 1;
          return (
            <li key={i} className="flex min-w-0 items-center gap-1.5">
              {i > 0 && <span aria-hidden="true" className="text-text-muted">/</span>}
              {item.href !== undefined && !last ? (
                <AppLink href={item.href} className="text-text-muted hover:text-text-primary">{item.label}</AppLink>
              ) : (
                <span aria-current={last ? "page" : undefined} className={last ? "font-medium text-text-primary" : "text-text-muted"}>{item.label}</span>
              )}
            </li>
          );
        })}
      </ol>
    </nav>
  );
}
